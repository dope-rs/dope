//! Fixed, exclusively owned UDP sockets sharing one bounded send queue.

use std::{marker, net, num::NonZero, pin};

use dope_core::{
    driver::{
        self,
        retained::flight,
        route::{self, Identity, indices::SlotIndex, kind::Recv, lease, table},
        settings::{self, claim, demands},
    },
    io::{
        fd::handles,
        recv,
        socket::{self, install::Install},
    },
};
use o3::{
    alloc::VecExt as _,
    base::num::bounded,
    buffer::pool,
    depot::{capacity, queue::indexed::fifo},
};

use crate::app::creation;
use crate::network::datagram::{
    RejectCause, Rejected, packet, plan, send,
    socket::{receive::Receive, sender::Sender},
};

mod raw;

/// One route with a fixed set of exclusively owned datagram sockets.
#[must_use = "a datagram group plan must be declared and consumed once"]
pub struct Plan<ID: Identity> {
    config: plan::Config,
    sockets: bounded::raw::NonZeroU32<1, { route::SLOT_MASK as u32 + 1 }>,
    route: marker::PhantomData<fn() -> ID>,
}

impl<ID: Identity> Plan<ID> {
    /// `sockets` includes the listener at slot zero.
    pub fn try_new(config: plan::Config, sockets: NonZero<u32>) -> Result<Self, table::Invalid> {
        let sockets = table::Capacity::try_nonzero(sockets)?;
        Ok(Self {
            config,
            sockets,
            route: marker::PhantomData,
        })
    }

    pub const fn capacity(&self) -> usize {
        self.sockets.into_usize()
    }

    pub const fn claim(&self) -> claim::Claim {
        claim::Claim::new(settings::Routes::singleton::<ID>())
            .files(demands::Files::only_out(demands::Outbound::new(
                capacity::Count::new(self.sockets.get()),
            )))
            .domains(self.config.domains())
            .schedule(demands::Schedule::fixed::<1, 1>())
    }

    /// Binds the listener and distinct ephemeral member sockets before activation.
    pub fn bind<'d>(
        self,
        first: net::SocketAddr,
        mut members: net::SocketAddr,
        driver: &mut driver::Local<'d>,
    ) -> Result<Group<'d, ID>, creation::Error> {
        members.set_port(0);
        let slots = table::Capacity::from(self.sockets);
        let prepared = plan::Plan::<ID, send::Routed>::new(self.config)
            .prepare_for::<Payload<'d>>(flight::Capacity::table(slots), driver)?;
        let flights = driver
            .storage()
            .try_flights(prepared.flights)
            .map_err(creation::Error::Allocation)?;
        let (flights, send) = flights.retained_pair();
        let ready = fifo::List::try_with(self.sockets.nonzero(), SlotIndex::ZERO)
            .map_err(creation::Error::Allocation)?;
        let mut storage = Vec::try_new(self.capacity()).map_err(creation::Error::Allocation)?;
        let mut owner = lease::Owner::<ID>::try_reserve(driver).map_err(creation::Error::Route)?;
        for slot in slots {
            let addr = if slot == SlotIndex::ZERO {
                first
            } else {
                members
            };
            let config = socket::Config::for_datagram(
                (slot == SlotIndex::ZERO && addr.port() != 0).then_some(socket::Reuse::Port),
            );
            let (fd, addr) = Install::bind_udp(owner.driver(), addr, config)
                .map_err(dope_net::BindingError::Bootstrap)
                .map_err(creation::Error::Binding)?;
            let target = fd.driver().targets().bind(slot, route::Epoch::INITIAL);
            let receive = Receive::new(target, &fd, prepared.retention);
            storage.push(Member { receive, fd, addr });
        }
        let claim = owner.into_claim();
        let floor = claim.next_epoch();
        Ok(Group {
            members: storage.into_boxed_slice(),
            sender: prepared.sender.commit(send, floor),
            flights,
            owner: claim.into_owner(),
            ready,
            deferred: false,
            send_first: false,
        })
    }
}

pub enum Payload<'d> {
    Pooled(pool::Cursor),
    Packet(recv::Lease<'d>),
}

impl AsRef<[u8]> for Payload<'_> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Pooled(value) => value.as_ref(),
            Self::Packet(value) => value.as_ref(),
        }
    }
}

#[pin_project::pin_project(!Unpin, PinnedDrop)]
pub struct Group<'d, ID: Identity> {
    members: Box<[Member<'d, ID>]>,
    sender: Sender<'d, ID, Payload<'d>, send::Routed>,
    flights: flight::Slots<'d, <ID as route::Materialize<Recv>>::With>,
    owner: lease::Owner<'d, ID>,
    ready: fifo::List<SlotIndex>,
    deferred: bool,
    send_first: bool,
}

#[pin_project::pinned_drop]
impl<ID: Identity> PinnedDrop for Group<'_, ID> {
    fn drop(self: pin::Pin<&mut Self>) {
        let this = self.as_ref().get_ref();
        this.owner.advance_to(this.sender.next_generation());
    }
}

pub(in crate::network::datagram) struct Member<'d, ID: Identity> {
    pub(in crate::network::datagram) receive: Receive<'d, ID>,
    pub(in crate::network::datagram) fd: handles::Datagram<'d>,
    pub(in crate::network::datagram) addr: net::SocketAddr,
}

impl<'d, ID: Identity> Group<'d, ID> {
    pub fn queue_packet<'turn>(
        self: pin::Pin<&mut Self>,
        packet: packet::Packet<'turn, 'd>,
        slot: SlotIndex,
        address: net::SocketAddr,
    ) -> Result<(), Rejected<packet::Packet<'turn, 'd>>> {
        let this = self.project();
        let Some(member) = this.members.get(slot.index().get() as usize) else {
            return Err(Rejected::new(
                packet,
                RejectCause::Slot {
                    requested: slot,
                    capacity: this.members.len(),
                },
            ));
        };
        this.sender
            .try_receive(packet.into_lease(), address, slot)
            .map_err(|rejected| {
                let (value, cause) = rejected.into_parts();
                Rejected::new(packet::Packet::new(value), cause)
            })?;
        if !member.receive.is_live() {
            mark(this.ready, slot);
        }
        Ok(())
    }

    pub fn queue_pooled(
        self: pin::Pin<&mut Self>,
        cursor: pool::Cursor,
        slot: SlotIndex,
        address: net::SocketAddr,
    ) -> Result<(), Rejected<pool::Cursor>> {
        let this = self.project();
        let Some(member) = this.members.get(slot.index().get() as usize) else {
            return Err(Rejected::new(
                cursor,
                RejectCause::Slot {
                    requested: slot,
                    capacity: this.members.len(),
                },
            ));
        };
        this.sender.buffer(cursor, address, slot)?;
        if !member.receive.is_live() {
            mark(this.ready, slot);
        }
        Ok(())
    }
}

fn mark(ready: &mut fifo::List<SlotIndex>, slot: SlotIndex) {
    if let Some(entry) = ready.vacant_entry(slot.index().get()) {
        entry.push_back(slot);
    }
}
