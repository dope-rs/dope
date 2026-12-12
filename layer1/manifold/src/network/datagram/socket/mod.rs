use dope_core::dope_sys::io::reactor::event::{Entry, Item, Report, Retryable, kind::Recv};
use std::{convert::Infallible, marker::PhantomData, ops::ControlFlow, pin, task::Poll};

use dope_core::{
    driver::{
        self,
        life::{self, finish},
        receive, result,
        retained::{arm, flight},
        route::{self, Identity},
        schedule::{self, app, ready},
    },
    io::{
        datagram::{Decoded, ReceiveError},
        event::{self, Dispatch, Selected, net::Owned},
        fd::handles,
        transfer::{self, Length as _},
    },
};
use o3::{base::cell::region, buffer::storage::provided};

use crate::network::datagram::{Delivery, Received, Tag, packet};

mod drain;
pub mod raw;
mod step;

pub use drain::Drain;
pub use step::Step;

type Member<'event, 'd, ID, T> =
    event::Member<'event, 'd, Entry<flight::Complete<'d>, Recv, Item<T>>, PhantomData<ID>>;

pub enum Event<'event, 'd, ID: Identity, S = event::Member<'event, 'd, Owned<'d>, PhantomData<ID>>>
{
    Receive(Received<'event, 'd, ID::Path>),
    Send(S),
    Return(ControlFlow<Dispatch<'event, 'd, PhantomData<ID>>>),
}

#[pin_project::pin_project]
pub struct Receive<'d, ID: Identity> {
    arm: arm::State<'d, Tag<ID, Recv>>,
    ready: ready::Handle<'d>,
    retry: Option<receive::Attempt<'d>>,
}

pub trait Complete<'event, 'd, ID: Identity>: Sized {
    fn complete<const EOF: bool>(
        self,
        receive: pin::Pin<&mut Receive<'d, ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Delivery<'event, 'd, ID, Received<'event, 'd, ID::Path>>;
}

trait Incoming<'event, 'd, ID: Identity>: Sized {
    fn apply<const EOF: bool, S>(
        self,
        receive: pin::Pin<&mut Receive<'d, ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID, S>;
}

impl<'event, 'd, ID: Identity, T: Incoming<'event, 'd, ID>> Complete<'event, 'd, ID> for T {
    fn complete<const EOF: bool>(
        self,
        receive: pin::Pin<&mut Receive<'d, ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Delivery<'event, 'd, ID, Received<'event, 'd, ID::Path>> {
        match self.apply::<EOF, Infallible>(receive, driver) {
            Event::Receive(packet) => ControlFlow::Continue(Some(packet)),
            Event::Return(flow) => {
                flow?;
                ControlFlow::Continue(None)
            }
        }
    }
}

impl<'d, ID: Identity> Receive<'d, ID> {
    pub fn dispatch<'event>(
        self: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, PhantomData<ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID> {
        match event.select() {
            Selected::RecvData(member) => member.apply::<false, _>(self, driver),
            Selected::RecvEof(member) => member.apply::<true, _>(self, driver),
            Selected::RecvCancelled(member) => member.apply::<false, _>(self, driver),
            Selected::RecvExhausted(member) => member.apply::<false, _>(self, driver),
            Selected::RecvStarved(member) => member.apply::<false, _>(self, driver),
            Selected::RecvFailed(member) => member.apply::<false, _>(self, driver),
            Selected::SendOwned(member) => Event::Send(member),
            other => Event::Return(ControlFlow::Break(other.dispatch())),
        }
    }

    pub(in crate::network::datagram) fn new(
        target: route::Target<'d, Tag<ID, Recv>>,
        fd: &handles::Datagram<'d>,
    ) -> Self {
        let ready = fd.ready_handle();
        ready.set_target(target.dispatch());
        Self {
            arm: arm::State::new(target),
            ready,
            retry: None,
        }
    }

    pub(in crate::network::datagram) fn arm<'turn>(
        self: pin::Pin<&mut Self>,
        fd: &handles::Datagram<'d>,
        flights: &flight::raw::Slots<'d, Tag<ID, Recv>>,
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
        let result = match arming.recv(driver, flights, fd) {
            arm::Submission::Armed => {
                if let Some(retry) = this.retry.take() {
                    retry.commit();
                }
                Ok(())
            }
            arm::Submission::Deferred => Ok(()),
            arm::Submission::Failed(error) => {
                receive::Registration::clear(*this.ready);
                *this.retry = None;
                Err(error)
            }
        };
        let _permit = lease.commit();
        result
    }

    fn control<'event, T, S>(
        self: pin::Pin<&mut Self>,
        member: Member<'event, 'd, ID, T>,
        result: Result<transfer::Len, dope_core::Errno>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID, S> {
        let this = self.project();
        let done = member.get();
        let target = done.token();
        let flow = done.flow();
        match this.arm.complete(target, flow) {
            arm::Disposition::Discard => {
                return Event::Return(ControlFlow::Break(member.dispatch()));
            }
            arm::Disposition::Probe => Self::settle(this.arm, *this.ready),
            arm::Disposition::Deliver | arm::Disposition::Retiring => {}
        }
        drop(member);
        driver.received(target, flow, result);
        Event::Return(ControlFlow::Continue(()))
    }

    fn settle(arm: &mut arm::State<'d, Tag<ID, Recv>>, target: ready::Handle<'d>) {
        receive::Registration::clear(target);
        arm.settle_probe();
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
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        receive::Registration::clear(*this.ready);
        *this.retry = None;
        this.arm.stop(&mut *driver);
    }

    pub fn resume(self: pin::Pin<&mut Self>) {
        let this = self.project();
        match receive::Registration::try_acquire(*this.ready) {
            Ok(reg) => match reg.resume() {
                Ok(Poll::Ready(retry)) => {
                    if this.retry.is_none() && this.arm.resume() == arm::Resume::Resumed {
                        *this.retry = Some(retry);
                    }
                }
                Ok(Poll::Pending) => (),
                Err(receive::Stale) => {
                    this.arm.resume();
                }
            },
            Err(receive::Absent) => {
                this.arm.resume();
            }
        }
    }

    pub fn retry_stop(
        self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        self.project().arm.stop(&mut *driver);
    }

    pub fn finish(
        self: pin::Pin<&mut Self>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        receive::Registration::clear(*this.ready);
        *this.retry = None;
        this.arm.finish(proof);
    }
}

impl<'event, 'd, ID: Identity> Incoming<'event, 'd, ID>
    for Member<'event, 'd, ID, crate::Received<'d>>
{
    fn apply<const EOF: bool, S>(
        self,
        receive: pin::Pin<&mut Receive<'d, ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID, S> {
        let this = receive.project();
        'delivery: {
            let done = self.get();
            match this.arm.complete(done.token(), done.flow()) {
                arm::Disposition::Discard => {
                    return Event::Return(ControlFlow::Break(self.dispatch()));
                }
                arm::Disposition::Retiring => break 'delivery,
                arm::Disposition::Deliver => {}
                arm::Disposition::Probe => match receive::Registration::try_acquire(*this.ready) {
                    Ok(reg) => {
                        if let Err(receive::Stale) = reg.cancel() {
                            this.arm.settle_probe();
                            break 'delivery;
                        }
                        this.arm.settle_probe();
                    }
                    Err(receive::Absent) => this.arm.settle_probe(),
                },
            }
            let (_, _, buffer) = self.consume();
            return Event::Receive(match Decoded::decode(buffer.into_inner()) {
                Decoded::Packet { source, payload } => Ok((
                    source,
                    packet::Packet::new(payload.bill::<provided::raw::Paid<ID::Path>>()),
                )),
                Decoded::Address { error, .. } => Err(ReceiveError::Address(error)),
                Decoded::Rejected(failed) => Err(ReceiveError::Rejected(failed.discard())),
                Decoded::Truncated(failed) => Err(ReceiveError::Truncated(failed.discard())),
            });
        }
        let (target, flow, buffer) = self.consume();
        let result = Ok(buffer.len());
        drop(buffer);
        driver.received(target, flow, result);
        Event::Return(ControlFlow::Continue(()))
    }
}

impl<'event, 'd, ID: Identity> Incoming<'event, 'd, ID>
    for Member<'event, 'd, ID, receive::Exhausted<'d>>
{
    fn apply<const EOF: bool, S>(
        self,
        receive: pin::Pin<&mut Receive<'d, ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID, S> {
        let this = receive.project();
        let pending = 'registration: {
            let done = self.get();
            match this.arm.complete(done.token(), done.flow()) {
                arm::Disposition::Discard => {
                    return Event::Return(ControlFlow::Break(self.dispatch()));
                }
                arm::Disposition::Retiring => break 'registration self,
                arm::Disposition::Deliver | arm::Disposition::Probe => {}
            }
            let reg = match receive::Registration::try_acquire(*this.ready) {
                Ok(reg) => reg,
                Err(receive::Absent) => break 'registration self,
            };
            let retry = match self.register(reg) {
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
            return Event::Return(ControlFlow::Continue(()));
        };
        let done = pending.get();
        let target = done.token();
        let flow = done.flow();
        drop(pending);
        driver.received(target, flow, Err(dope_core::Errno::NO_BUFFER_SPACE));
        Event::Return(ControlFlow::Continue(()))
    }
}

impl<'event, 'd, ID: Identity> Incoming<'event, 'd, ID>
    for Member<'event, 'd, ID, dope_core::Errno>
{
    fn apply<const EOF: bool, S>(
        self,
        receive: pin::Pin<&mut Receive<'d, ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID, S> {
        let this = receive.project();
        let done = self.get();
        match this.arm.complete(done.token(), done.flow()) {
            arm::Disposition::Discard => return Event::Return(ControlFlow::Break(self.dispatch())),
            arm::Disposition::Retiring => {
                let target = done.token();
                let flow = done.flow();
                let result = Err(*done.data());
                drop(self);
                driver.received(target, flow, result);
                return Event::Return(ControlFlow::Continue(()));
            }
            arm::Disposition::Probe => Receive::<ID>::settle(this.arm, *this.ready),
            arm::Disposition::Deliver => {}
        }
        let (done, _) = self.take();
        Event::Receive(Err(ReceiveError::Socket(done.into_batch().2)))
    }
}

impl<'event, 'd, ID: Identity> Incoming<'event, 'd, ID> for Member<'event, 'd, ID, ()> {
    fn apply<const EOF: bool, S>(
        self,
        receive: pin::Pin<&mut Receive<'d, ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID, S> {
        let result = if EOF {
            Ok(transfer::Len::ZERO)
        } else {
            Err(dope_core::Errno::CANCELED)
        };
        receive.control(self, result, driver)
    }
}

impl<'event, 'd, ID: Identity> Incoming<'event, 'd, ID> for Member<'event, 'd, ID, Retryable> {
    fn apply<const EOF: bool, S>(
        self,
        receive: pin::Pin<&mut Receive<'d, ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID, S> {
        let result = Err((*self.get().data()).into());
        receive.control(self, result, driver)
    }
}
