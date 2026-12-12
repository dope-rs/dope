//! Fixed, exclusively owned UDP sockets sharing one bounded send queue.

use o3::base::num::Epoch;
use std::{marker, net, num::NonZero};

use dope_core::{
    driver::{
        self,
        retained::flight,
        route::{self, Identity, indices::SlotIndex, table},
        settings::{self, claim, demands},
    },
    io::{
        fd::handles,
        socket::{Config, Reuse, install::Install},
    },
};
use o3::{
    alloc::VecExt as _,
    base::{cell::region, num::bounded},
    buffer::{pool, resident},
    depot::{capacity, queue::indexed::fifo},
};

use crate::app::creation;
use crate::network::datagram::{
    Billed, plan, send,
    socket::{self, Receive},
};

pub mod raw;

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
            .schedule(settings::Schedule::fixed::<1, 1>())
    }

    /// Binds the listener and distinct ephemeral member sockets before activation.
    pub fn bind<'d>(
        self,
        first: net::SocketAddr,
        mut members: net::SocketAddr,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, ID::Path>,
        domains: &'d mut (resident::Domain, resident::Domain),
    ) -> Result<raw::State<'d, ID>, creation::Error> {
        members.set_port(0);
        let slots = table::Capacity::from(self.sockets);
        let prepared = plan::Plan::<ID, send::Routed>::new(self.config)
            .prepare_for::<Payload<'d, ID::Path>>(
                flight::Capacity::table(slots),
                driver,
                seed,
                Epoch::INITIAL,
                domains,
            )?;
        let flights = driver
            .storage()
            .try_flights(prepared.flights)
            .map_err(creation::Error::Allocation)?;
        let (flights, send) = flights.split();
        let ready = fifo::List::try_with(self.sockets.nonzero(), SlotIndex::ZERO)
            .map_err(creation::Error::Allocation)?;
        let mut storage = Vec::try_new(self.capacity()).map_err(creation::Error::Allocation)?;
        for slot in slots {
            let addr = if slot == SlotIndex::ZERO {
                first
            } else {
                members
            };
            let config = Config::<false>::for_datagram(
                (slot == SlotIndex::ZERO && addr.port() != 0).then_some(Reuse::Port),
            );
            let (fd, addr) = Install::bind_udp(driver, addr, config)
                .map_err(dope_net::BindingError::Bootstrap)
                .map_err(creation::Error::Binding)?;
            let target = fd.driver().targets().bind(slot, Epoch::INITIAL);
            let receive = Receive::new(target, &fd);
            storage.push(Member { receive, fd, addr });
        }
        Ok(raw::State {
            members: storage.into_boxed_slice(),
            sender: socket::raw::Sender::new(
                prepared.pending,
                prepared.capacity,
                prepared.bytes,
                prepared.space,
                send,
                prepared.route,
            ),
            flights,
            ready,
            deferred: false,
            send_first: false,
        })
    }
}

pub enum Payload<'d, P: resident::Payer> {
    Pooled(pool::Cursor),
    Packet(Billed<'d, P>),
}

impl<P: resident::Payer> AsRef<[u8]> for Payload<'_, P> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Pooled(value) => value.as_ref(),
            Self::Packet(value) => value.as_ref(),
        }
    }
}

pub(in crate::network::datagram) struct Member<'d, ID: Identity> {
    pub(in crate::network::datagram) receive: Receive<'d, ID>,
    pub(in crate::network::datagram) fd: handles::Datagram<'d>,
    pub(in crate::network::datagram) addr: net::SocketAddr,
}
