use std::{marker, ops};

use dope_core::driver::{
    self,
    route::{Identity, KeyTag},
};
use dope_manifold::client::{app::failure::Observed, attempt, close, conn, session};
use dope_manifold::client::open as opening;
use dope_manifold::network::wire;
use o3::buffer::{self, hold, resident};
use session::{
    codec,
    policy::{Compatible, end, start},
    response, turns,
};

use crate::common::{
    contract::codec::Pending,
    manifold::client::{Report, error::Error},
};

/// One test application and receive contract consumed at installation.
#[repr(transparent)]
pub struct Value<T, I = ()> {
    value: T,
    contract: marker::PhantomData<I>,
}

pub type PendingSession<T, const N: usize = 1> = Value<T, Pending<N>>;

impl<T, I> Value<T, I> {
    pub const fn new(value: T) -> Self {
        Self {
            value,
            contract: marker::PhantomData,
        }
    }
}

impl<T, I> ops::Deref for Value<T, I> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.value
    }
}

impl<T, I> ops::DerefMut for Value<T, I> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.value
    }
}

impl<'d, T, const N: usize> session::Parser<'d> for PendingSession<T, N>
where
    Self: session::Session<'d, Codec = Pending<N>>,
{
    type Response = response::Immediate;

    fn decode<S>(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Step<response::Direct>
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let next = {
            let limit = input.limit();
            let (source, _) = input.parts();
            codec::Step::wait(source, limit, None)
        };
        input.direct();
        next
    }

    fn decode_eof<S>(
        &mut self,
        input: &mut codec::mode::Ingress<'d, Self::Codec, S>,
        _: &resident::Budget<'d>,
        flow: &mut <Self::Response as response::Plan>::Flow,
        work: &mut dope_core::driver::schedule::app::Work<'_, 'd>,
        ctx: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
    ) -> codec::Run
    where
        S: buffer::Cursor + hold::raw::Retain<'d> + buffer::raw::Consume,
    {
        let ended = {
            let input = input.parts();
            if input.0.as_ref().is_empty() {
                Ok(codec::Finish::Empty)
            } else {
                ctx.request(close::Directive::reconnect(close::Reason::Protocol));
                Err(response::Direct::Committed)
            }
        };
        input.finish(self, ended, flow, work, ctx)
    }
}

impl<'d, T: AsRef<Report>, I> session::Failed<'d> for Value<T, I>
where
    Self: session::Session<'d, Failure = Observed>,
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.value.as_ref().faults.record(Error::Connect(cause));
    }
}

impl<'d, T: AsRef<Report>, I> session::Exhausted<'d> for Value<T, I>
where
    Self: session::Session<'d>,
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.value.as_ref().faults.record(Error::Exhaust(cause));
    }
}

impl<'d, T, I, W, ID: Identity> Compatible<'d, 'd, W, ID> for Value<T, I>
where
    Self: session::Session<'d, ID>,
    W: wire::Spec + 'd,
    T: start::Sink<'d, 'd, W, ID> + end::Sink<'d, 'd, W, ID>,
{
    type Open = T;
    type Terminal = T;

    fn open(&self) -> &T {
        &self.value
    }

    fn terminal(&self) -> &T {
        &self.value
    }
}
