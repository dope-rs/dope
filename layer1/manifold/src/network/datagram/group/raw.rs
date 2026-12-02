use std::{marker::PhantomData, net, ops::ControlFlow, pin};

use dope_core::{
    driver::{
        self,
        life::{self, finish},
        result,
        route::{self, Identity, indices::SlotIndex},
        schedule::{self, app, maint},
    },
    io::{self, datagram::ReceiveError, event, recv},
};
use o3::{
    base::cell::region,
    buffer::{self, pool},
};

use crate::network::datagram::{
    group::{Group, Payload, mark},
    packet, send,
    socket::Drain,
};

impl<'d, ID: Identity> Group<'d, ID> {
    pub fn data<'event>(
        self: pin::Pin<&mut Self>,
        event: event::Member<'event, 'd, event::net::recv::Data<'d>, PhantomData<ID>>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<
        event::Dispatch<'event, 'd, PhantomData<ID>>,
        Option<(
            SlotIndex,
            Result<(net::SocketAddr, packet::Packet<'event, 'd>), ReceiveError>,
        )>,
    > {
        let this = self.project();
        let slot = event.get().token().slot();
        let Some(member) = this.members.get_mut(slot.index().get() as usize) else {
            return ControlFlow::Break(event.into_dispatch());
        };
        let received = pin::Pin::new(&mut member.receive).data(event, &mut *driver);
        if !member.receive.is_live() {
            mark(this.ready, slot);
        }
        ControlFlow::Continue(match received? {
            Some(packet) => Some((slot, packet)),
            None => None,
        })
    }

    pub fn eof<'event>(
        self: pin::Pin<&mut Self>,
        event: event::Member<'event, 'd, event::net::recv::Completion<'d>, PhantomData<ID>>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<
        event::Dispatch<'event, 'd, PhantomData<ID>>,
        Option<(
            SlotIndex,
            Result<(net::SocketAddr, packet::Packet<'event, 'd>), ReceiveError>,
        )>,
    > {
        let this = self.project();
        let slot = event.get().token().slot();
        let Some(member) = this.members.get_mut(slot.index().get() as usize) else {
            return ControlFlow::Break(event.into_dispatch());
        };
        let received = pin::Pin::new(&mut member.receive).eof(event, &mut *driver);
        if !member.receive.is_live() {
            mark(this.ready, slot);
        }
        ControlFlow::Continue(match received? {
            Some(packet) => Some((slot, packet)),
            None => None,
        })
    }

    pub fn cancelled<'event>(
        self: pin::Pin<&mut Self>,
        event: event::Member<'event, 'd, event::net::recv::Completion<'d>, PhantomData<ID>>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<
        event::Dispatch<'event, 'd, PhantomData<ID>>,
        Option<(
            SlotIndex,
            Result<(net::SocketAddr, packet::Packet<'event, 'd>), ReceiveError>,
        )>,
    > {
        let this = self.project();
        let slot = event.get().token().slot();
        let Some(member) = this.members.get_mut(slot.index().get() as usize) else {
            return ControlFlow::Break(event.into_dispatch());
        };
        let received = pin::Pin::new(&mut member.receive).cancelled(event, &mut *driver);
        if !member.receive.is_live() {
            mark(this.ready, slot);
        }
        ControlFlow::Continue(match received? {
            Some(packet) => Some((slot, packet)),
            None => None,
        })
    }

    pub fn exhausted<'event>(
        self: pin::Pin<&mut Self>,
        event: event::Member<
            'event,
            'd,
            event::net::recv::Completion<'d, route::Route, driver::receive::Exhausted<'d>>,
            PhantomData<ID>,
        >,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<
        event::Dispatch<'event, 'd, PhantomData<ID>>,
        Option<(
            SlotIndex,
            Result<(net::SocketAddr, packet::Packet<'event, 'd>), ReceiveError>,
        )>,
    > {
        let this = self.project();
        let slot = event.get().token().slot();
        let Some(member) = this.members.get_mut(slot.index().get() as usize) else {
            return ControlFlow::Break(event.into_dispatch());
        };
        let received = pin::Pin::new(&mut member.receive).exhausted(event, &mut *driver);
        if !member.receive.is_live() {
            mark(this.ready, slot);
        }
        ControlFlow::Continue(match received? {
            Some(packet) => Some((slot, packet)),
            None => None,
        })
    }

    pub fn starved<'event>(
        self: pin::Pin<&mut Self>,
        event: event::Member<
            'event,
            'd,
            event::net::recv::Completion<'d, route::Route, event::net::recv::Retryable>,
            PhantomData<ID>,
        >,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<
        event::Dispatch<'event, 'd, PhantomData<ID>>,
        Option<(
            SlotIndex,
            Result<(net::SocketAddr, packet::Packet<'event, 'd>), ReceiveError>,
        )>,
    > {
        let this = self.project();
        let slot = event.get().token().slot();
        let Some(member) = this.members.get_mut(slot.index().get() as usize) else {
            return ControlFlow::Break(event.into_dispatch());
        };
        let received = pin::Pin::new(&mut member.receive).starved(event, &mut *driver);
        if !member.receive.is_live() {
            mark(this.ready, slot);
        }
        ControlFlow::Continue(match received? {
            Some(packet) => Some((slot, packet)),
            None => None,
        })
    }

    pub fn failed<'event>(
        self: pin::Pin<&mut Self>,
        event: event::Member<
            'event,
            'd,
            event::net::recv::Completion<'d, route::Route, dope_core::Errno>,
            PhantomData<ID>,
        >,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<
        event::Dispatch<'event, 'd, PhantomData<ID>>,
        Option<(
            SlotIndex,
            Result<(net::SocketAddr, packet::Packet<'event, 'd>), ReceiveError>,
        )>,
    > {
        let this = self.project();
        let slot = event.get().token().slot();
        let Some(member) = this.members.get_mut(slot.index().get() as usize) else {
            return ControlFlow::Break(event.into_dispatch());
        };
        let received = pin::Pin::new(&mut member.receive).failed(event, &mut *driver);
        if !member.receive.is_live() {
            mark(this.ready, slot);
        }
        ControlFlow::Continue(match received? {
            Some(packet) => Some((slot, packet)),
            None => None,
        })
    }

    pub fn complete<'event>(
        self: pin::Pin<&mut Self>,
        member: event::Member<'event, 'd, event::net::send::Owned<'d>, PhantomData<ID>>,
    ) -> ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>, Option<send::Outcome>> {
        match self.project().sender.complete(member) {
            Ok(outcome) => ControlFlow::Continue(outcome),
            Err(member) => ControlFlow::Break(member.into_dispatch()),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.sender.is_empty()
    }

    pub fn is_accepting(&self) -> bool {
        self.sender.is_accepting()
    }

    pub fn local_addr(&self, slot: SlotIndex) -> Option<net::SocketAddr> {
        self.members
            .get(slot.index().get() as usize)
            .map(|member| member.addr)
    }

    pub fn send_first(self: pin::Pin<&mut Self>, work: app::Work<'_, 'd>) -> bool {
        let this = self.project();
        *this.deferred = false;
        let first = *this.send_first;
        if work.remaining() != 0 {
            *this.send_first = !first;
        }
        first
    }

    /// # Safety
    /// Retain this exact installed group until terminal completion or native quiescence.
    pub unsafe fn arm(
        mut self: pin::Pin<&mut Self>,
        work: app::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<(), (SlotIndex, result::SubmitError)> {
        let this = self.as_mut().project();
        while work.remaining() != 0 {
            let Some(slot) = this.ready.pop_front() else {
                break;
            };
            // SAFETY: this fixed-domain ready queue contains only its own member indices.
            let member = unsafe { this.members.get_unchecked_mut(slot.index().get() as usize) };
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
        Ok(())
    }

    /// # Safety
    /// Retain the installed group and its exact message storage through completion or quiescence.
    pub unsafe fn send(
        mut self: pin::Pin<&mut Self>,
        work: app::Work<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<Option<send::Transfer<'d, ID>>, result::SubmitError> {
        let this = self.as_mut().project();
        let result = this
            .sender
            .send_routed(this.members, work, driver.context());
        if let Err(error) = result {
            self.fail(error, &mut *driver);
        }
        result
    }

    fn fail(
        self: pin::Pin<&mut Self>,
        error: result::SubmitError,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let this = self.project();
        this.sender.fail(error);
        for member in this.members.iter_mut() {
            pin::Pin::new(&mut member.receive).stop(&mut *driver);
        }
    }

    pub fn stop(self: pin::Pin<&mut Self>, driver: &mut life::Lifecycle<'d, impl io::Report>) {
        let this = self.project();
        this.sender.stop();
        for member in this.members.iter_mut() {
            pin::Pin::new(&mut member.receive).stop(&mut *driver);
        }
    }

    pub fn retry_stop(
        self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        for member in self.project().members.iter_mut() {
            pin::Pin::new(&mut member.receive).retry_stop(&mut *driver);
        }
    }

    pub fn retire(self: pin::Pin<&mut Self>, work: maint::Work<'_, 'd>) -> Option<send::Outcome> {
        let (_, outcome, payload) = self.project().sender.retire(work)?;
        drop(payload);
        Some(outcome)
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

    pub fn activate(
        self: pin::Pin<&mut Self>,
        target: route::Erased<'d, route::kind::Any>,
    ) -> bool {
        if target.route() != ID::ROUTE || target.epoch() != route::Epoch::INITIAL {
            return false;
        }
        let this = self.project();
        let slot = target.slot();
        let Some(member) = this.members.get_mut(slot.index().get() as usize) else {
            return false;
        };
        pin::Pin::new(&mut member.receive).resume();
        mark(this.ready, slot);
        *this.deferred = false;
        true
    }

    pub fn finish_sends<'turn>(
        self: pin::Pin<&'turn mut Self>,
        proof: &finish::Finish<'_, 'd, impl io::Report>,
    ) -> Drain<'turn, 'd, ID, Payload<'d>, send::Routed> {
        self.project().sender.finish(proof)
    }

    pub fn finish_receive(
        self: pin::Pin<&mut Self>,
        proof: &mut finish::Finish<'_, 'd, impl io::Report>,
    ) {
        for member in self.project().members.iter_mut() {
            pin::Pin::new(&mut member.receive).finish(proof);
        }
    }
}

// SAFETY: both variants retain their original stable initialized byte extent.
unsafe impl buffer::raw::Source for Payload<'_> {}

// SAFETY: this only moves the same pooled owner into its actual send variant.
unsafe impl<'d> o3::mem::raw::Convert<Payload<'d>> for pool::Cursor {
    fn into(self) -> Payload<'d> {
        Payload::Pooled(self)
    }
}

// SAFETY: this only moves the admitted native owner without changing its byte extent.
unsafe impl<'d> o3::mem::raw::Convert<Payload<'d>> for recv::Lease<'d> {
    fn into(self) -> Payload<'d> {
        Payload::Packet(self)
    }
}
