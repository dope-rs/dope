use std::{convert::Infallible, marker, ops};

use dope_core::driver::{
    self,
    route::{Identity, KeyTag},
};
use dope_manifold::client::{app::failure::Observed, attempt, close, session};
use dope_manifold::network::connection::pool::change;
use dope_manifold::network::wire;
use o3::buffer;
use session::{
    codec,
    policy::{Compatible, end, start},
    response, turns,
};

use crate::common::{
    contract::codec::{Pending, errors::Truncated},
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
    type Mode = codec::mode::Plain;
    type Response = response::Immediate;
}

impl<'d, T, const N: usize> session::Plain<'d> for PendingSession<T, N>
where
    Self: session::Session<'d, Codec = Pending<N>>,
{
    type Delivery = response::Direct;

    fn reject(
        &mut self,
        _: Truncated,
        ctx: &mut turns::Context<'_, '_, 'd, Self::ConnState, Self::Send>,
    ) -> response::Direct {
        ctx.request(close::Directive::reconnect(close::Reason::Protocol));
        response::Direct::Committed
    }

    fn deliver<'input, R: buffer::Cursor>(
        &mut self,
        head: Infallible,
        _: &mut turns::Context<'_, '_, 'd, Self::ConnState, Self::Send>,
    ) -> response::Direct
    where
        'd: 'input,
    {
        match head {}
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
        _: &mut driver::Context<'_, 'd>,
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
        cause: change::opening::Exhaustion,
        _: &mut driver::Context<'_, 'd>,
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
