use std::{marker::PhantomData, net::SocketAddr, ops::ControlFlow, pin};
use {
    dope_core::dope_sys::io::reactor::event::{Entry, Item, Report, kind::Recv},
    o3::base::num::Epoch,
};

use dope_core::{
    driver::{
        life::{self, finish},
        result,
        retained::flight,
        route::{self, Identity, indices::SlotIndex, kind::Any, lease},
        schedule::{self, app},
    },
    io::{datagram::ReceiveError, event},
};
use o3::{
    base::cell::region,
    buffer::{self, pool},
    depot::queue::indexed::fifo,
    mem,
};

use crate::network::datagram::{
    RejectCause, Rejected,
    group::{Member, Payload},
    packet, send,
    socket::{Complete, Sender},
};

#[pin_project::pin_project(!Unpin, PinnedDrop)]
pub struct State<'d, ID: Identity> {
    pub(super) members: Box<[Member<'d, ID>]>,
    pub(super) sender: Sender<'d, ID, Payload<'d>, send::Routed>,
    pub(super) flights: flight::raw::Slots<'d, <ID as route::Materialize<Recv>>::With>,
    pub(super) owner: lease::Owner<'d, ID>,
    pub(super) ready: fifo::List<SlotIndex>,
    pub(super) deferred: bool,
    pub(super) send_first: bool,
}

#[pin_project::pinned_drop]
impl<ID: Identity> PinnedDrop for State<'_, ID> {
    fn drop(self: pin::Pin<&mut Self>) {
        let this = self.as_ref().get_ref();
        this.owner.advance_to(this.sender.generation());
    }
}

impl<'d, ID: Identity> State<'d, ID> {
    pub fn queue_packet<'turn>(
        self: pin::Pin<&mut Self>,
        packet: packet::Packet<'turn, 'd>,
        slot: SlotIndex,
        address: SocketAddr,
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
        address: SocketAddr,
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

    pub fn receive<'event, const EOF: bool, T>(
        self: pin::Pin<&mut Self>,
        event: event::Member<
            'event,
            'd,
            Entry<flight::Complete<'d>, Recv, Item<T>>,
            PhantomData<ID>,
        >,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<
        event::Dispatch<'event, 'd, PhantomData<ID>>,
        Option<(
            SlotIndex,
            Result<(SocketAddr, packet::Packet<'event, 'd>), ReceiveError>,
        )>,
    >
    where
        event::Member<'event, 'd, Entry<flight::Complete<'d>, Recv, Item<T>>, PhantomData<ID>>:
            Complete<'event, 'd, ID>,
    {
        let this = self.project();
        let slot = event.get().token().slot();
        let Some(member) = this.members.get_mut(slot.index().get() as usize) else {
            return ControlFlow::Break(event.dispatch());
        };
        let received = event.complete::<EOF>(pin::Pin::new(&mut member.receive), &mut *driver);
        if !member.receive.is_live() {
            mark(this.ready, slot);
        }
        ControlFlow::Continue(match received? {
            Some(packet) => Some((slot, packet)),
            None => None,
        })
    }

    pub fn sender(&self) -> &Sender<'d, ID, Payload<'d>, send::Routed> {
        &self.sender
    }

    pub fn sender_mut(self: pin::Pin<&mut Self>) -> &mut Sender<'d, ID, Payload<'d>, send::Routed> {
        self.project().sender
    }

    pub fn local_addr(&self, slot: SlotIndex) -> Option<SocketAddr> {
        self.members
            .get(slot.index().get() as usize)
            .map(|member| member.addr)
    }

    /// # Safety
    /// Retain this installed group and its exact message storage through native completion.
    pub unsafe fn submit(
        mut self: pin::Pin<&mut Self>,
        work: app::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), (SlotIndex, result::SubmitError)> {
        let this = self.as_mut().project();
        *this.deferred = false;
        let first = *this.send_first;
        if work.remaining() != 0 {
            *this.send_first = !first;
        }
        for send in [first, !first] {
            if send {
                loop {
                    let this = self.as_mut().project();
                    match this
                        .sender
                        .send_routed(this.members, work, driver.context())
                    {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(error) => {
                            self.fail(error, &mut *driver);
                            return Ok(());
                        }
                    }
                }
            } else {
                let this = self.as_mut().project();
                while work.remaining() != 0 {
                    let Some(slot) = this.ready.pop_front() else {
                        break;
                    };
                    // SAFETY: this fixed-domain ready queue contains only its own member indices.
                    let member =
                        unsafe { this.members.get_unchecked_mut(slot.index().get() as usize) };
                    if let Err(error) = pin::Pin::new(&mut member.receive).arm(
                        &member.fd,
                        this.flights,
                        work,
                        driver.context(),
                    ) {
                        self.fail(error, &mut *driver);
                        return Err((slot, error));
                    }
                    if !member.receive.is_live() {
                        mark(this.ready, slot);
                        *this.deferred = true;
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    fn fail(
        self: pin::Pin<&mut Self>,
        error: result::SubmitError,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        this.sender.phase.fail(error);
        for member in this.members.iter_mut() {
            pin::Pin::new(&mut member.receive).stop(&mut *driver);
        }
    }

    pub fn stop(
        self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        this.sender.phase.stop();
        for member in this.members.iter_mut() {
            pin::Pin::new(&mut member.receive).stop(&mut *driver);
        }
    }

    pub fn retry_stop(
        self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        for member in self.project().members.iter_mut() {
            pin::Pin::new(&mut member.receive).retry_stop(&mut *driver);
        }
    }

    pub fn progress(
        &self,
        token: &region::Token<region::Identity<'d>>,
        mut state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        self.sender.progress(token, state.as_deref_mut())?;
        if self.sender.is_accepting() {
            if !self.ready.is_empty() && !self.deferred {
                return ControlFlow::Break(());
            }
            if let Some(waits) = state {
                waits.event(token.proof());
            }
        } else {
            for member in self.members.iter() {
                member.receive.progress(token, state.as_deref_mut())?;
            }
        }
        ControlFlow::Continue(())
    }

    pub fn activate(self: pin::Pin<&mut Self>, target: route::Erased<'d, Any>) -> ControlFlow<()> {
        if target.route() != ID::ROUTE || target.epoch() != Epoch::INITIAL {
            return ControlFlow::Continue(());
        }
        let this = self.project();
        let slot = target.slot();
        let Some(member) = this.members.get_mut(slot.index().get() as usize) else {
            return ControlFlow::Continue(());
        };
        pin::Pin::new(&mut member.receive).resume();
        mark(this.ready, slot);
        *this.deferred = false;
        ControlFlow::Break(())
    }

    pub fn finish(
        self: pin::Pin<&mut Self>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        for member in self.project().members.iter_mut() {
            pin::Pin::new(&mut member.receive).finish(proof);
        }
    }
}

fn mark(ready: &mut fifo::List<SlotIndex>, slot: SlotIndex) {
    if let Some(entry) = ready.vacant_entry(slot.index().get()) {
        entry.push_back(slot);
    }
}

// SAFETY: both variants retain their original stable initialized byte extent.
unsafe impl buffer::raw::Source for Payload<'_> {}

// SAFETY: this only moves the same pooled owner into its actual send variant.
unsafe impl<'d> mem::raw::Convert<Payload<'d>> for pool::Cursor {
    fn into(self) -> Payload<'d> {
        Payload::Pooled(self)
    }
}

// SAFETY: this only moves the admitted native owner without changing its byte extent.
unsafe impl<'d> mem::raw::Convert<Payload<'d>> for crate::Received<'d> {
    fn into(self) -> Payload<'d> {
        Payload::Packet(self)
    }
}
