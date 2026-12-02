//! Fixed, exclusively owned UDP sockets sharing one bounded send queue.

use std::{net, pin};

use dope_core::{
    driver::{
        retained::flight,
        route::{self, Identity, indices::SlotIndex, kind::Recv, lease},
    },
    io::{fd::handles, recv},
};
use o3::{buffer::pool, depot::queue::indexed::fifo};

use crate::network::datagram::{
    RejectCause, Rejected, packet, send,
    socket::{receive::Receive, sender::Sender},
};

pub mod plan;
mod raw;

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
