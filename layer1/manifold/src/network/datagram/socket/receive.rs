use std::{net, ops::ControlFlow, pin, task::Poll};

use dope_core::{
    driver::{
        self,
        life::finish,
        receive, result,
        retained::{arm, flight},
        route::{self, Identity, kind::Recv},
        schedule::{self, app, ready},
    },
    io::{
        datagram::{Decoded, ReceiveError, Residency},
        event::{
            self,
            net::recv::{Completion, Outcome},
        },
        fd::handles,
    },
};
use o3::base::cell::region;

use crate::network::datagram::packet;

/// Packet delivery begins only after the mutable receive-state loan has ended.
type Received<'turn, 'd> =
    Option<Result<(net::SocketAddr, packet::Packet<'turn, 'd>), ReceiveError>>;

#[pin_project::pin_project]
pub(in crate::network::datagram) struct Receive<'d, ID: Identity> {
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
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<(), result::SubmitError> {
        let this = self.project();
        let arm = this.arm;
        let Some(lease) = work.lease() else { return Ok(()) };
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

    pub(in crate::network::datagram) fn route<'event, 'turn>(
        self: pin::Pin<&mut Self>,
        member: event::Member<'event, 'd, Completion<'d>>,
    ) -> ControlFlow<event::Occupied<'event, 'd>, Received<'turn, 'd>> {
        if route::Id::try_from(member.route()) != Ok(ID::ID) {
            return ControlFlow::Break(member.into_event());
        }
        let (done, vacant) = member.take();
        match self.complete(done) {
            ControlFlow::Continue(received) => ControlFlow::Continue(received),
            ControlFlow::Break(done) => ControlFlow::Break(vacant.insert(done.retire())),
        }
    }

    pub(in crate::network::datagram) fn complete<'turn>(
        self: pin::Pin<&mut Self>,
        done: Completion<'d>,
    ) -> ControlFlow<Completion<'d>, Received<'turn, 'd>> {
        let this = self.project();
        let mode = this.arm.complete(done.token(), done.flow());
        if matches!(mode, arm::Disposition::Discard | arm::Disposition::Retiring) {
            return ControlFlow::Break(done);
        }
        done.dispatch(|_, _, outcome| {
            let buffer = match outcome {
                Outcome::Data(buffer) => {
                    if mode == arm::Disposition::Probe {
                        let target = this.ready.target();
                        match receive::Registration::try_acquire(target) {
                            Ok(reg) => {
                                if let Err(receive::Stale) = reg.cancel() {
                                    this.arm.settle_probe();
                                    return ControlFlow::Break(Outcome::Data(buffer));
                                }
                                this.arm.settle_probe();
                            }
                            Err(receive::Absent) => this.arm.settle_probe(),
                        }
                    }
                    buffer
                }
                Outcome::Exhausted(proof) => {
                    let target = this.ready.target();
                    let reg = match receive::Registration::try_acquire(target) {
                        Ok(reg) => reg,
                        Err(receive::Absent) => {
                            return ControlFlow::Break(Outcome::Exhausted(proof));
                        }
                    };
                    match reg.exhausted(proof) {
                        Ok(Poll::Ready(retry)) => {
                            if this.retry.is_none() {
                                *this.retry = Some(retry);
                            }
                        }
                        Ok(Poll::Pending) => {
                            this.arm.wait();
                        }
                        Err(stopped) => {
                            let (state, receive::Stale) = stopped;
                            return ControlFlow::Break(Outcome::Exhausted(state));
                        }
                    }
                    return ControlFlow::Continue(None);
                }
                Outcome::Failed(error) => {
                    if mode == arm::Disposition::Probe {
                        Self::settle(this.arm, this.ready.target());
                    }
                    return ControlFlow::Continue(Some(Err(ReceiveError::Socket(error))));
                }
                control @ (Outcome::Eof | Outcome::Cancelled | Outcome::Starved(_)) => {
                    if mode == arm::Disposition::Probe {
                        Self::settle(this.arm, this.ready.target());
                    }
                    return ControlFlow::Break(control);
                }
            };
            ControlFlow::Continue(Some(match Decoded::decode(buffer) {
                Decoded::Packet { source, payload } => Ok((source, packet::Packet::new(payload))),
                Decoded::Address { error, .. } => Err(ReceiveError::Address(error)),
                Decoded::Rejected(failed) => Err(ReceiveError::Rejected(failed.discard())),
                Decoded::Truncated(failed) => Err(ReceiveError::Truncated(failed.discard())),
            }))
        })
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
        driver: &mut driver::Context<'_, 'd>,
    ) {
        let this = self.project();
        let target = this.ready.target();
        receive::Registration::clear(target);
        *this.retry = None;
        this.arm.stop(driver);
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
        driver: &mut driver::Context<'_, 'd>,
    ) {
        self.project().arm.stop(driver);
    }

    pub(in crate::network::datagram) fn finish(
        self: pin::Pin<&mut Self>,
        proof: &mut finish::Finish<'_, 'd>,
    ) {
        let this = self.project();
        let target = this.ready.target();
        receive::Registration::clear(target);
        *this.retry = None;
        this.arm.finish(proof);
    }
}
