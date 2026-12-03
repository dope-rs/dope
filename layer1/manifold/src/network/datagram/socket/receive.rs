use std::{marker::PhantomData, net, ops::ControlFlow, pin, task::Poll};

use dope_core::{
    driver::{
        self,
        life::{self, finish},
        receive, result,
        retained::{arm, flight},
        route::{self, Identity, kind::Recv},
        schedule::{self, app, ready},
    },
    io::{
        self,
        datagram::{Decoded, ReceiveError, Residency},
        event::{
            self,
            net::recv::{Completion, Data, Retryable},
        },
        fd::handles,
        transfer,
    },
};
use o3::base::cell::region;

use crate::network::datagram::packet;

/// Packet delivery begins only after the mutable receive-state loan has ended.
type Received<'turn, 'd> =
    Option<Result<(net::SocketAddr, packet::Packet<'turn, 'd>), ReceiveError>>;

#[pin_project::pin_project]
pub struct Receive<'d, ID: Identity> {
    arm: arm::raw::State<'d, <ID as route::Materialize<Recv>>::With>,
    retention: packet::Retainer<'d>,
    ready: ready::Handle<'d>,
    retry: Option<receive::Attempt<'d>>,
}

impl<'d, ID: Identity> Receive<'d, ID> {
    pub(in crate::network::datagram) fn new(
        target: route::Target<'d, <ID as route::Materialize<Recv>>::With>,
        fd: &handles::Datagram<'d>,
        keep: packet::Retainer<'d>,
    ) -> Self {
        let ready = fd.ready_handle();
        ready.set_target(target.dispatch());
        Self {
            arm: arm::raw::State::new(target),
            retention: keep,
            ready,
            retry: None,
        }
    }

    pub(in crate::network::datagram) fn arm<'turn>(
        self: pin::Pin<&mut Self>,
        fd: &handles::Datagram<'d>,
        flights: &flight::Slots<'d, <ID as route::Materialize<Recv>>::With>,
        work: app::Work<'turn, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), result::SubmitError> {
        let this = self.project();
        let arm = this.arm;
        let Some(lease) = work.lease() else {
            return Ok(());
        };
        let arming = if this.retry.is_some() {
            arm.begin_retry()
        } else {
            arm.begin()
        };
        let Some(arming) = arming else { return Ok(()) };
        let retry = this.retry.take();
        let sent = arming.recv(driver, flights, fd);
        let result = match sent {
            arm::Submission::Armed => {
                if let Some(retry) = retry {
                    retry.commit();
                }
                Ok(())
            }
            arm::Submission::Deferred => {
                *this.retry = retry;
                Ok(())
            }
            arm::Submission::Failed(error) => {
                receive::Registration::clear(this.ready.target());
                drop(retry);
                Err(error)
            }
        };
        let _permit = lease.commit();
        result
    }

    pub fn data<'event>(
        self: pin::Pin<&mut Self>,
        member: event::Member<'event, 'd, Data<'d>, PhantomData<ID>>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>, Received<'event, 'd>> {
        let this = self.project();
        'delivery: {
            let done = member.get();
            match this.arm.complete(done.token(), done.flow()) {
                arm::Disposition::Discard => return ControlFlow::Break(member.dispatch()),
                arm::Disposition::Retiring => break 'delivery,
                arm::Disposition::Deliver => {}
                arm::Disposition::Probe => {
                    let target = this.ready.target();
                    match receive::Registration::try_acquire(target) {
                        Ok(reg) => {
                            if let Err(receive::Stale) = reg.cancel() {
                                this.arm.settle_probe();
                                break 'delivery;
                            }
                            this.arm.settle_probe();
                        }
                        Err(receive::Absent) => this.arm.settle_probe(),
                    }
                }
            }
            let (_, _, buffer) = member.consume();
            return ControlFlow::Continue(Some(match Decoded::decode(buffer.into_inner()) {
                Decoded::Packet { source, payload } => Ok((source, packet::Packet::new(payload))),
                Decoded::Address { error, .. } => Err(ReceiveError::Address(error)),
                Decoded::Rejected(failed) => Err(ReceiveError::Rejected(failed.discard())),
                Decoded::Truncated(failed) => Err(ReceiveError::Truncated(failed.discard())),
            }));
        }
        let (target, flow, buffer) = member.consume();
        let result = Ok(buffer.len());
        drop(buffer);
        driver.received(target, flow, result);
        ControlFlow::Continue(None)
    }

    pub fn exhausted<'event>(
        self: pin::Pin<&mut Self>,
        member: event::Member<
            'event,
            'd,
            Completion<'d, route::Route, receive::Exhausted<'d>>,
            PhantomData<ID>,
        >,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>, Received<'event, 'd>> {
        let this = self.project();
        let member = 'registration: {
            let done = member.get();
            match this.arm.complete(done.token(), done.flow()) {
                arm::Disposition::Discard => return ControlFlow::Break(member.dispatch()),
                arm::Disposition::Retiring => break 'registration member,
                arm::Disposition::Deliver | arm::Disposition::Probe => {}
            }
            let reg = match receive::Registration::try_acquire(this.ready.target()) {
                Ok(reg) => reg,
                Err(receive::Absent) => break 'registration member,
            };
            let retry = match member.register(reg) {
                Ok(retry) => retry,
                Err((member, receive::Stale)) => break 'registration member,
            };
            match retry {
                Poll::Ready(retry) => {
                    if this.retry.is_none() {
                        *this.retry = Some(retry);
                    }
                }
                Poll::Pending => this.arm.wait(),
            }
            return ControlFlow::Continue(None);
        };
        let done = member.get();
        let target = done.token();
        let flow = done.flow();
        drop(member);
        driver.received(target, flow, Err(dope_core::Errno::NO_BUFFER_SPACE));
        ControlFlow::Continue(None)
    }

    pub fn failed<'event>(
        self: pin::Pin<&mut Self>,
        member: event::Member<
            'event,
            'd,
            Completion<'d, route::Route, dope_core::Errno>,
            PhantomData<ID>,
        >,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>, Received<'event, 'd>> {
        let this = self.project();
        let done = member.get();
        match this.arm.complete(done.token(), done.flow()) {
            arm::Disposition::Discard => return ControlFlow::Break(member.dispatch()),
            arm::Disposition::Retiring => {
                let target = done.token();
                let flow = done.flow();
                let result = Err(*done.value());
                drop(member);
                driver.received(target, flow, result);
                return ControlFlow::Continue(None);
            }
            arm::Disposition::Probe => Self::settle(this.arm, this.ready.target()),
            arm::Disposition::Deliver => {}
        }
        let (done, _) = member.take();
        ControlFlow::Continue(Some(Err(ReceiveError::Socket(done.into_parts().2))))
    }

    pub fn eof<'event>(
        self: pin::Pin<&mut Self>,
        member: event::Member<'event, 'd, Completion<'d>, PhantomData<ID>>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>, Received<'event, 'd>> {
        self.control(member, Ok(transfer::Len::ZERO), driver)
    }

    pub fn cancelled<'event>(
        self: pin::Pin<&mut Self>,
        member: event::Member<'event, 'd, Completion<'d>, PhantomData<ID>>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>, Received<'event, 'd>> {
        self.control(member, Err(dope_core::Errno::CANCELED), driver)
    }

    pub fn starved<'event>(
        self: pin::Pin<&mut Self>,
        member: event::Member<'event, 'd, Completion<'d, route::Route, Retryable>, PhantomData<ID>>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>, Received<'event, 'd>> {
        let result = Err((*member.get().value()).into());
        self.control(member, result, driver)
    }

    fn control<'event, T>(
        self: pin::Pin<&mut Self>,
        member: event::Member<'event, 'd, Completion<'d, route::Route, T>, PhantomData<ID>>,
        result: Result<transfer::Len, dope_core::Errno>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>, Received<'event, 'd>> {
        let this = self.project();
        let done = member.get();
        let target = done.token();
        let flow = done.flow();
        match this.arm.complete(target, flow) {
            arm::Disposition::Discard => return ControlFlow::Break(member.dispatch()),
            arm::Disposition::Probe => Self::settle(this.arm, this.ready.target()),
            arm::Disposition::Deliver | arm::Disposition::Retiring => {}
        }
        drop(member);
        driver.received(target, flow, result);
        ControlFlow::Continue(None)
    }

    fn settle(
        arm: &mut arm::raw::State<'d, <ID as route::Materialize<Recv>>::With>,
        target: ready::Target<'d>,
    ) {
        receive::Registration::clear(target);
        arm.settle_probe();
    }

    pub(in crate::network::datagram) fn retainer(&self) -> packet::Retainer<'d> {
        self.retention
    }

    pub(in crate::network::datagram) fn residency(&self) -> Option<Residency> {
        self.retention.residency()
    }

    pub(in crate::network::datagram) fn wake_target(&self) -> ready::Target<'d> {
        self.ready.target()
    }

    pub(in crate::network::datagram) fn is_live(&self) -> bool {
        self.arm.is_live()
    }

    pub(in crate::network::datagram) fn progress(
        &self,
        region: &region::Token<region::Identity<'d>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if self.arm.progress()?
            && let Some(waits) = state
        {
            waits.event(region.proof());
        }
        ControlFlow::Continue(())
    }

    pub(in crate::network::datagram) fn stop(
        self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        let this = self.project();
        let target = this.ready.target();
        receive::Registration::clear(target);
        *this.retry = None;
        this.arm.stop(&mut *driver);
    }

    pub(in crate::network::datagram) fn resume(self: pin::Pin<&mut Self>) {
        let this = self.project();
        let target = this.ready.target();
        match receive::Registration::try_acquire(target) {
            Ok(reg) => match reg.resume() {
                Ok(Poll::Ready(retry)) => {
                    if this.retry.is_none() && this.arm.try_resume() == arm::Resume::Resumed {
                        *this.retry = Some(retry);
                    }
                }
                Ok(Poll::Pending) => (),
                Err(receive::Stale) => {
                    this.arm.resume();
                }
            },
            Err(receive::Absent) => this.arm.resume(),
        }
    }

    pub(in crate::network::datagram) fn retry_stop(
        self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        self.project().arm.stop(&mut *driver);
    }

    pub(in crate::network::datagram) fn finish(
        self: pin::Pin<&mut Self>,
        proof: &mut finish::Finish<'_, 'd, impl io::Report>,
    ) {
        let this = self.project();
        let target = this.ready.target();
        receive::Registration::clear(target);
        *this.retry = None;
        this.arm.finish(proof);
    }
}
