use dope_core::dope_sys::io::reactor::event::{Report, kind::Recv};
use std::{marker::PhantomData, ops::ControlFlow, pin, task::Poll};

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
        event::{self, Dispatch, Entry, Item, Selected, net::Owned},
        fd::handles,
        transfer::Length as _,
    },
};
use o3::{base::cell::region, buffer::storage::provided, depot::queue::resident::fifo};

use crate::network::datagram::{Received, Tag, packet};

mod drain;
mod sender;
mod state;
mod step;

pub use drain::Drain;
pub use sender::Sender;
pub use state::State;
pub use step::Step;

type Member<'event, 'd, ID, T> =
    event::Member<'event, 'd, Entry<'d, Recv, Item<T>>, PhantomData<ID>>;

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
    fn apply<S>(
        self,
        receive: pin::Pin<&mut Receive<'d, ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID, S>;
}

impl<'d, ID: Identity> Receive<'d, ID> {
    pub fn dispatch<'event>(
        self: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, PhantomData<ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID> {
        match event.select() {
            Selected::RecvData(member) => member.apply(self, driver),
            Selected::RecvControl(member) => member.apply(self, driver),
            Selected::SendOwned(member) => Event::Send(member),
            other => Event::Return(ControlFlow::Break(other.dispatch())),
        }
    }

    pub(in crate::network::datagram) fn new(
        target: route::Target<'d, Tag<ID, Recv>>,
        fd: &handles::Datagram<'d>,
    ) -> Self {
        use dope_core::io::socket::raw::Endpoint as _;

        let ready = fd.receiver();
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
        match receive::Registration::try_acquire(*this.ready).map(receive::Registration::resume) {
            Ok(Ok(Poll::Ready(retry))) => {
                if this.retry.is_none() && this.arm.resume() == arm::Resume::Resumed {
                    *this.retry = Some(retry);
                }
            }
            Ok(Ok(Poll::Pending)) => (),
            Ok(Err(
                fifo::State::Gone
                | fifo::State::Waiting
                | fifo::State::Granted
                | fifo::State::Stale,
            ))
            | Err(receive::Absent) => {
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

impl<'event, 'd, ID: Identity> Complete<'event, 'd, ID>
    for Member<'event, 'd, ID, crate::Received<'d>>
{
    fn apply<S>(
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
                    provided::raw::Turn::new(
                        payload.bill::<provided::raw::Paid<ID::Path>>(),
                        packet::Dispatch(()),
                    ),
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

impl<'event, 'd, ID: Identity> Complete<'event, 'd, ID>
    for Member<'event, 'd, ID, event::Control<'d>>
{
    fn apply<S>(
        self,
        receive: pin::Pin<&mut Receive<'d, ID>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Event<'event, 'd, ID, S> {
        let this = receive.project();
        let done = self.get();
        let target = done.token();
        let flow = done.flow();
        let action = this.arm.complete(target, flow);
        if action == arm::Disposition::Discard {
            return Event::Return(ControlFlow::Break(self.dispatch()));
        }
        let (done, _slot) = self.take();
        let (_, _, control) = done.into_batch();
        let result = control.result();
        if action != arm::Disposition::Retiring {
            match control {
                event::Control::Exhausted(proof) => {
                    if let Ok(reg) = receive::Registration::try_acquire(*this.ready)
                        && let Ok(retry) = reg.exhausted(proof)
                    {
                        match retry {
                            Poll::Ready(retry) => {
                                if this.retry.is_none() {
                                    *this.retry = Some(retry);
                                }
                            }
                            Poll::Pending => this.arm.wait(),
                        }
                        return Event::Return(ControlFlow::Continue(()));
                    }
                }
                other => {
                    if action == arm::Disposition::Probe {
                        receive::Registration::clear(*this.ready);
                        this.arm.settle_probe();
                    }
                    if let event::Control::Failed(error) = other {
                        return Event::Receive(Err(ReceiveError::Socket(error)));
                    }
                }
            }
        }
        driver.received(target, flow, result);
        Event::Return(ControlFlow::Continue(()))
    }
}
