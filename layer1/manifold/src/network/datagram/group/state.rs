use std::{convert::Infallible, marker::PhantomData, net::SocketAddr, ops::ControlFlow, pin};
use {
    dope_core::dope_sys::io::reactor::event::{Report, kind::Recv},
    o3::base::num::Epoch,
};

use dope_core::{
    driver::{
        life::{self, finish},
        result,
        retained::flight,
        route::{self, Identity, indices::SlotIndex, kind::Any},
        schedule::{self, app},
    },
    io::event,
    io::event::{Entry, Item},
};
use o3::{base::cell::region, buffer::pool, depot::queue::indexed::fifo::forward};

use crate::network::datagram::{
    Delivery, Key, Native, Received, RejectCause, Rejected, Routed, Tag,
    group::Member,
    send,
    socket::{self, Complete},
};

type Sender<'d, ID> =
    socket::Sender<'d, ID, Routed<'d, <ID as Identity>::Path>, send::Routed<'d, ID>>;

#[pin_project::pin_project(!Unpin)]
pub struct State<'d, ID: Identity> {
    pub(super) members: forward::Store<Member<'d, ID>, (), Key<'d, ID>>,
    pub(super) sender: Sender<'d, ID>,
    pub(super) flights: flight::raw::Slots<'d, Tag<ID, Recv>>,
    pub(super) deferred: bool,
    pub(super) send_first: bool,
}

pub struct Queue<'a, 'd, ID: Identity>(pin::Pin<&'a mut State<'d, ID>>);

impl<'d, ID: Identity> Queue<'_, 'd, ID> {
    pub fn queue_packet<'turn>(
        &mut self,
        packet: Native<'turn, 'd, ID::Path>,
        slot: SlotIndex,
        address: SocketAddr,
    ) -> Result<(), Rejected<Native<'turn, 'd, ID::Path>>> {
        let this = self.0.as_mut().project();
        let Some(row) = this.members.entry(slot.index().get()) else {
            return Err(Rejected::new(
                packet,
                RejectCause::Slot {
                    requested: slot,
                    capacity: this.members.capacity(),
                },
            ));
        };
        this.sender.try_receive(packet, address, row.key())?;
        if !row.get().receive.is_live() {
            row.mark();
        }
        Ok(())
    }

    pub fn queue_pooled(
        &mut self,
        cursor: pool::Cursor,
        slot: SlotIndex,
        address: SocketAddr,
    ) -> Result<(), Rejected<pool::Cursor>> {
        use o3::buffer::bytes::bounded::raw::Branch as _;

        let this = self.0.as_mut().project();
        let Some(row) = this.members.entry(slot.index().get()) else {
            return Err(Rejected::new(
                cursor,
                RejectCause::Slot {
                    requested: slot,
                    capacity: this.members.capacity(),
                },
            ));
        };
        let ((entry, charge), cursor) = this
            .sender
            .pending
            .admit_buffer(this.sender.phase, cursor)?;
        entry.push(cursor.left(), address, row.key(), charge);
        if !row.get().receive.is_live() {
            row.mark();
        }
        Ok(())
    }
}

impl<'d, ID: Identity> State<'d, ID> {
    pub fn queue(self: pin::Pin<&mut Self>) -> Queue<'_, 'd, ID> {
        Queue(self)
    }

    pub fn receive<'event, T>(
        self: pin::Pin<&mut Self>,
        event: event::Member<'event, 'd, Entry<'d, Recv, Item<T>>, PhantomData<ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Delivery<'event, 'd, ID, (SlotIndex, Received<'event, 'd, ID::Path>)>
    where
        event::Kind<'d>: From<Entry<'d, Recv, Item<T>>>,
        event::Member<'event, 'd, Entry<'d, Recv, Item<T>>, PhantomData<ID>>:
            Complete<'event, 'd, ID>,
    {
        let this = self.project();
        let slot = event.get().token().slot();
        let Some(mut row) = this.members.entry(slot.index().get()) else {
            return ControlFlow::Break(event.dispatch());
        };
        let receive = &mut row.get_mut().receive;
        let received = event.apply::<Infallible>(pin::Pin::new(receive), driver);
        if !row.get().receive.is_live() {
            row.mark();
        }
        match received {
            socket::Event::Receive(packet) => ControlFlow::Continue(Some((slot, packet))),
            socket::Event::Return(flow) => {
                flow?;
                ControlFlow::Continue(None)
            }
        }
    }

    pub fn sender(&self) -> &Sender<'d, ID> {
        &self.sender
    }

    pub fn sender_mut(self: pin::Pin<&mut Self>) -> &mut Sender<'d, ID> {
        self.project().sender
    }

    pub fn local_addr(&self, slot: SlotIndex) -> Option<SocketAddr> {
        self.members
            .get(slot.index().get())
            .map(|member| member.addr)
    }

    pub fn submit(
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
                    let sent = this.sender.send(this.members, work, driver.context());
                    match sent {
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
                    let Some(front) = this.members.front() else {
                        break;
                    };
                    let mut row = front.pop();
                    let member = row.get_mut();
                    if let Err(error) = pin::Pin::new(&mut member.receive).arm(
                        &member.fd,
                        this.flights,
                        work,
                        driver.context(),
                    ) {
                        let slot = SlotIndex::from_index(row.key().position().into_index());
                        self.fail(error, &mut *driver);
                        return Err((slot, error));
                    }
                    if !member.receive.is_live() {
                        row.push();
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
            if !self.members.is_empty() && !self.deferred {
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
        let Some(mut row) = this.members.entry(slot.index().get()) else {
            return ControlFlow::Continue(());
        };
        pin::Pin::new(&mut row.get_mut().receive).resume();
        row.mark();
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
