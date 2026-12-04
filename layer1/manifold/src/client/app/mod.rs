use std::{convert::Infallible, ops::ControlFlow, task};

use dope_core::driver::{
    self,
    route::{Identity, KeyTag},
    schedule::{self, app::Work, clock, ready},
};
use dope_net::link::egress::data;
use o3::{
    base::{cell::region, time::Positive},
    mem::slot,
};

use crate::{
    app::{
        Maintain,
        receive::{self, limits::Retention},
    },
    client::{
        attempt, close,
        conn::{self, open},
        session,
    },
    network::{
        conn::egress::{self, metadata::Queue},
        wire::{self, receive::Chunk, terminal},
    },
};

pub mod connect;
pub mod failure;
pub mod request;
pub mod resume;

pub struct Output<'a, 'd, S, B: data::raw::Payload<'d>, ID: Identity = KeyTag<0>> {
    pub id: conn::Id<'d, ID>,
    pub state: &'a mut S,
    pub close: &'a conn::Closing,
    pub queue: Queue<'a, 'd, B>,
    pub driver: &'a mut driver::Local<'d>,
    pub input: session::Input,
}

pub trait Prepare<'d, S, B: data::raw::Payload<'d>, ID: Identity = KeyTag<0>> {
    fn prepare(self, output: Output<'_, 'd, S, B, ID>);
}

impl<'d, S, B: data::raw::Payload<'d>, ID: Identity> Prepare<'d, S, B, ID> for Infallible {
    fn prepare(self, _: Output<'_, 'd, S, B, ID>) {
        match self {}
    }
}

pub trait Stop {
    fn stop(self);
}

impl Stop for Infallible {
    fn stop(self) {
        match self {}
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum Fence {
    Ready,
    Pending,
}

#[must_use = "connection admission must be committed or rejected"]
pub enum Admission {
    Attached,
    Rejected(close::Directive),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Inbound {
    Quiescent,
    Awaiting(Positive),
}

const _: () = assert!(size_of::<Fence>() == 1);

pub trait SendEvents<'d, T, ID: Identity = KeyTag<0>>: Sized {
    fn sent(
        self,
        id: conn::Id<'d, ID>,
        pending: egress::Pending,
        token: &mut region::Token<region::Identity<'d, 1>>,
    );

    fn cancel(
        self,
        payload: slot::Occupied<'_, T>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
    }
}

impl<'d, T, ID: Identity> SendEvents<'d, T, ID> for Infallible {
    fn sent(
        self,
        _: conn::Id<'d, ID>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        match self {}
    }
}

pub(in crate::client) fn cancel<'d, T, ID: Identity>(
    events: Option<impl SendEvents<'d, T, ID>>,
    payload: slot::Occupied<'_, T>,
    token: &mut region::Token<region::Identity<'d, 1>>,
) {
    match events {
        Some(events) => events.cancel(payload, token),
        None => drop(payload),
    }
}

pub trait Application<'w, 'd: 'w, W, ID: Identity + 'd = KeyTag<0>>: Sized
where
    W: wire::Spec + 'd,
{
    type ConnState: Default;
    type Continuation: resume::Mode<'w, 'd, W, Self, ID>;
    type Connect: connect::Mode;
    type Failure: failure::Mode;
    type Send: data::raw::Payload<'d>;
    type Requests: request::Mode;

    fn quiesce(&self, _: conn::Id<'d, ID>, _: &mut driver::Local<'d>) -> task::Poll<()> {
        task::Poll::Ready(())
    }

    fn output(&mut self) -> Option<impl Prepare<'d, Self::ConnState, Self::Send, ID>> {
        None::<Infallible>
    }

    fn send_events(&mut self) -> Option<impl SendEvents<'d, Self::Send, ID>> {
        None::<Infallible>
    }

    fn take_close(&self, _: conn::Id<'d, ID>) -> Option<close::Directive> {
        None
    }

    fn withdraw(&mut self, _: conn::Id<'d, ID>, _: &mut Self::ConnState) -> Fence {
        Fence::Ready
    }

    fn send_failed(
        &self,
        _: conn::Id<'d, ID>,
        failure: conn::Transmit,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        Some(failure)
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        id: conn::Id<'d, ID>,
        state: &mut Self::ConnState,
        close: &impl close::Request,
        ready: ready::Target<'d>,
        queue: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    );

    fn clear_recv(
        &self,
        _: conn::Id<'d, ID>,
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        egress::Cleared::Done
    }

    fn eof(
        &mut self,
        _: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: terminal::End,
    ) -> ControlFlow<()> {
        ControlFlow::Break(())
    }

    fn fence(
        &self,
        _: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Fence {
        Fence::Ready
    }

    fn policy(
        &self,
        _: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: close::Reason,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        close::Policy::Reconnect
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, ID, Self>,
        state: slot::Occupied<'_, impl AsMut<Self::ConnState>>,
        _: &close::Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        drop(state);
    }

    fn maintenance(&mut self) -> Option<impl Maintain<'d>> {
        None::<Infallible>
    }

    fn stopping(&mut self) -> Option<impl Stop> {
        None::<Infallible>
    }

    fn progress(
        &self,
        _: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }
}

pub trait Requests<'w, 'd: 'w, W, ID: Identity + 'd = KeyTag<0>>:
    Application<'w, 'd, W, ID, Requests = request::Enabled>
where
    W: wire::Spec + 'd,
{
    fn drain(
        &self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    );
}

pub trait Connected<'w, 'd: 'w, W, ID: Identity + 'd = KeyTag<0>, R = (), I = ()>:
    Application<'w, 'd, W, ID>
where
    W: wire::Spec + 'd,
{
    fn register(
        &self,
        _: &<Self::Connect as connect::Mode>::Activation<'_, 'd, ID, R, I>,
    ) -> Admission {
        Admission::Attached
    }

    fn connect(
        &mut self,
        active: <Self::Connect as connect::Mode>::Activation<'_, 'd, ID, R, I>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        queue: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    );
}

pub trait Exhausted<'w, 'd: 'w, W, ID: Identity + 'd = KeyTag<0>, R = ()>:
    Application<'w, 'd, W, ID>
where
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, ID, R>,
        cause: open::Exhaustion,
        driver: &mut driver::Local<'d>,
    );
}

pub trait Failed<'w, 'd: 'w, W, ID: Identity + 'd = KeyTag<0>, R = ()>:
    Application<'w, 'd, W, ID, Failure = failure::Observed>
where
    W: wire::Spec + 'd,
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, ID, R>,
        cause: attempt::ConnectFault,
        driver: &mut driver::Local<'d>,
    );
}

pub trait Owned<'w, 'd: 'w, W, ID: Identity + 'd = KeyTag<0>>:
    Application<'w, 'd, W, ID, Continuation = resume::Complete>
where
    W: wire::Spec + 'd,
{
    const RETENTION: Retention;

    fn retention(&self) -> Retention {
        Self::RETENTION
    }

    fn chunk(
        &mut self,
        id: conn::Id<'d, ID>,
        chunk: Chunk<'w, 'd, W>,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure>;
}
