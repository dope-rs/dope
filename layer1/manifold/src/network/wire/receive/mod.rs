use std::marker;

use dope_core::{
    driver::{receive::credit, route::Identity},
    io::{recv, transfer},
};
use mode::access;
use o3::buffer::write::consume;
use reserve::Completion as _;

use crate::network::wire::{self, receive, terminal};

pub mod discard;
pub mod eof;
pub mod mode;
pub mod publication;
pub mod raw;
pub mod reserve;
pub mod scoped;

pub type Reserve<W> = <<W as wire::Spec>::Receive as Policy<W>>::Reserve;

/// Receive conversion selected by the wire.
pub trait Policy<W: wire::Spec<Receive = Self>>: Sized {
    type Batch<'input>: Iterator<Item: o3::buffer::bytes::TryRetain + 'input> + raw::Batch
    where
        W: 'input;
    type Cursor<'w, 'd>: access::Cursor<'d> + o3::buffer::hold::raw::Retain<'d> + 'w
    where
        W: 'w,
        'd: 'w;
    type Native<'w, 'd>: access::Cursor<'d> + Into<Chunk<'w, 'd, W, mode::Disabled>> + 'w
    where
        W: 'w,
        'd: 'w;
    type Eof: crate::network::connection::slot::recv::Capture<W>;
    type Reserve: reserve::Kind<W>;
    type Credit: mode::Credit;
    type Discard: discard::Policy;
    type Publication: publication::Policy;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<W>>::Transaction<'a, 'w, 'd, ID>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, W>>,
    ) -> Self::Batch<'input>
    where
        W: 'w,
        'd: 'w,
        'w: 'a + 'input;

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<W>>::Transaction<'a, 'w, 'd, ID>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, W>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a;
}

/// Direct, prefix-preserving plaintext receive conversion.
pub struct Transparent<D = mode::Enabled>(marker::PhantomData<fn() -> D>);

impl<W, D> Policy<W> for Transparent<D>
where
    W: wire::Spec<Receive = Self>,
    D: discard::Policy,
{
    type Batch<'input>
        = std::option::IntoIter<&'input [u8]>
    where
        W: 'input;
    type Cursor<'w, 'd>
        = recv::Shared<'d>
    where
        W: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = recv::Lease<'d>
    where
        W: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Direct;
    type Credit = mode::Disabled;
    type Discard = D;
    type Publication = publication::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Guard<ID, W>,
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, W>>,
    ) -> Self::Batch<'input>
    where
        W: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let output = Some(&*bytes).into_iter();
        txn.complete();
        drop(end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: reserve::Guard<ID, W>,
        bytes: recv::Lease<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, W>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        let output = Some(bytes);
        txn.complete();
        drop(end);
        output
    }
}

/// A wire cursor and its statically selected receive-credit obligation.
#[repr(transparent)]
pub struct Chunk<
    'w,
    'd: 'w,
    W: wire::Spec + 'w,
    C: mode::Credit = <<W as wire::Spec>::Receive as receive::Policy<W>>::Credit,
> {
    inner: (
        <W::Receive as receive::Policy<W>>::Cursor<'w, 'd>,
        C::Guard<'d>,
    ),
}

impl<'w, 'd: 'w, W: wire::Spec + 'w> Chunk<'w, 'd, W, mode::Disabled> {
    pub fn from_raw(inner: <W::Receive as receive::Policy<W>>::Cursor<'w, 'd>) -> Self {
        Self { inner: (inner, ()) }
    }
}

impl<'w, 'd: 'w, W> From<recv::Lease<'d>> for Chunk<'w, 'd, W, mode::Disabled>
where
    W: wire::Spec + 'w,
    W::Receive: Policy<W, Cursor<'w, 'd> = recv::Shared<'d>>,
{
    fn from(lease: recv::Lease<'d>) -> Self {
        Self::from_raw(lease.into_shared())
    }
}

// SAFETY: head selection, shared views and prefix consumption all delegate to inner.0.
unsafe impl<'w, 'd: 'w, W: wire::Spec + 'w> access::Cursor<'d>
    for Chunk<'w, 'd, W, mode::Disabled>
{
    fn head_len(&self) -> Result<Option<transfer::NonZero>, consume::scope::Error> {
        access::Cursor::head_len(&self.inner.0)
    }

    fn successor(&mut self) -> Result<Option<transfer::NonZero>, consume::scope::Error> {
        access::Cursor::successor(&mut self.inner.0)
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'w> Chunk<'w, 'd, W, mode::Disabled>
where
    W::Receive: receive::Policy<W, Credit = mode::Enabled>,
{
    pub(crate) fn retain(self, credit: credit::Return<'d>) -> Chunk<'w, 'd, W, mode::Enabled> {
        Chunk {
            inner: (self.inner.0, credit),
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> transfer::Length for Chunk<'w, 'd, W, C> {
    fn len(&self) -> transfer::Len {
        self.inner.0.len()
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> AsRef<[u8]> for Chunk<'w, 'd, W, C> {
    fn as_ref(&self) -> &[u8] {
        self.inner.0.as_ref()
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> consume::Consume for Chunk<'w, 'd, W, C> {
    fn remaining(&self) -> usize {
        self.inner.0.as_ref().len()
    }

    fn try_consume(&mut self, amount: usize) -> Result<(), consume::Error> {
        self.inner.0.try_consume(amount)
    }

    fn consume_max(&mut self, max: usize) -> usize {
        self.inner.0.consume_max(max)
    }
}

const _: () = {
    use std::mem;

    use dope_core::io::recv;
    assert!(
        mem::size_of::<Chunk<'static, 'static, wire::Identity>>()
            == mem::size_of::<recv::Shared<'static>>()
    );
    assert!(
        mem::size_of::<Option<Chunk<'static, 'static, wire::Identity>>>()
            == mem::size_of::<Option<recv::Shared<'static>>>()
    );
};
