use dope_core::driver::{
    self,
    route::{Identity, KeyTag},
    schedule::{self, clock, ready},
};
use dope_net::link::egress::data;
use o3::{
    base::{cell::region, time::Positive},
    mem::slot,
};

use crate::{
    app::receive,
    client::{attempt, close, conn, session},
    network::{connection::egress, wire},
};

pub mod connect;
pub mod failure;
pub mod request;
pub mod resume;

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

pub trait Application<'w, 'd: 'w, W, ID: Identity = KeyTag<0>>: Sized
where
    W: wire::Spec + 'd,
{
    type ConnState: Default;
    type Continuation;
    type Receipt: Default;
    type Connect: connect::Mode;
    type Failure: failure::Mode;
    type Send: data::raw::Payload<'d>;
    type Requests: request::Mode;

    fn receipt(
        &self,
        _: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: &region::Token<region::Identity<'d>>,
    ) -> Self::Receipt {
        Self::Receipt::default()
    }

    fn received(
        &mut self,
        _: Self::Receipt,
        _: bool,
        _: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
    ) {
    }

    fn quiesce(&self, _: conn::Id<'d, ID>, _: &mut driver::Local<'d>) -> std::task::Poll<()> {
        std::task::Poll::Ready(())
    }

    fn flush(
        &mut self,
        _: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Self::Send>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, ID>,
    ) {
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, ID>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
    }

    fn settled(
        &mut self,
        _: conn::Id<'d, ID>,
        payload: slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
    }

    fn cancel(
        &mut self,
        _: slot::Occupied<'_, Self::Send>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
    }

    fn take_close(&self, _: conn::Id<'d, ID>) -> Option<close::Directive> {
        None
    }

    fn withdraw(&mut self, _: conn::Id<'d, ID>, _: &mut Self::ConnState) -> Fence {
        Fence::Ready
    }

    fn transmit_failed(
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
        queue: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    );

    fn quarantine(
        &self,
        id: conn::Id<'d, ID>,
        state: &mut Self::ConnState,
        reason: close::Reason,
        region: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    );

    fn clear_send(
        &mut self,
        _: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: close::Reason,
        _: schedule::app::Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        egress::Cleared::Done
    }

    fn clear_recv(
        &self,
        _: conn::Id<'d, ID>,
        _: close::Reason,
        _: schedule::app::Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        egress::Cleared::Done
    }

    fn eof(
        &mut self,
        _: conn::Id<'d, ID>,
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: receive::End,
    ) -> bool {
        false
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
        proof: conn::Retired<'d, ID, Self>,
        state: &mut Self::ConnState,
        reason: &close::Reason,
        transmit: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    );

    fn park(
        &mut self,
        _: schedule::app::Work<'_, 'd>,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
    }

    fn shutdown(&mut self) {}

    fn progress(
        &self,
        _: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> std::ops::ControlFlow<()> {
        std::ops::ControlFlow::Continue(())
    }

    fn inbound(
        &self,
        _: conn::Id<'d, ID>,
        _: &Self::ConnState,
        _: o3::base::time::Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> Inbound {
        Inbound::Quiescent
    }
}

pub trait Requests<'w, 'd: 'w, W, ID: Identity + 'd = KeyTag<0>>:
    Application<'w, 'd, W, ID, Requests = request::Enabled>
where
    W: wire::Spec + 'd,
    Self::Continuation: resume::Mode<'w, 'd, W, Self, ID>,
{
    fn drain(
        &self,
        conn: &mut session::Connection<'w, 'd, ID, Self, W>,
        requests: &mut request::Requests<'_, '_, 'd, Self::Send, ID>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    );
}

pub trait Connected<'w, 'd: 'w, W, ID: Identity = KeyTag<0>, R = (), I = ()>:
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
        activation: <Self::Connect as connect::Mode>::Activation<'_, 'd, ID, R, I>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        queue: egress::Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    );
}

pub trait Exhausted<'w, 'd: 'w, W, ID: Identity = KeyTag<0>, R = ()>:
    Application<'w, 'd, W, ID>
where
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, ID, R>,
        cause: crate::client::open::Exhaustion,
        driver: &mut driver::Local<'d>,
    );
}

pub trait Failed<'w, 'd: 'w, W, ID: Identity = KeyTag<0>, R = ()>:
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

pub trait Owned<'w, 'd: 'w, W, ID: Identity = KeyTag<0>>:
    Application<'w, 'd, W, ID, Continuation = resume::Complete>
where
    W: wire::Spec + 'd,
{
    const RETENTION: receive::limits::Retention;

    fn retention(&self) -> receive::limits::Retention {
        Self::RETENTION
    }

    fn chunk(
        &mut self,
        id: conn::Id<'d, ID>,
        chunk: wire::receive::Chunk<'w, 'd, W>,
        receipt: Self::Receipt,
        region: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(), receive::Failure>;
}
