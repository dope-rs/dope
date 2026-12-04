use crate::network::conn::slot::recv;
use o3::buffer::{self, bytes, hold, resident, storage, write::consume::scope};
use std::marker;
use std::mem::MaybeUninit;
use std::option;

use dope_core::{
    driver::{receive::credit, route::Identity},
    io::transfer,
};
use o3::buffer::write::consume;

use crate::network::wire::{self, receive, terminal};

pub mod discard;
pub mod eof;
pub mod mode;
pub mod publish;
pub mod raw;
pub mod reserve;
pub mod scoped;

/// Receive conversion selected by the wire.
pub trait Policy<W: wire::Spec<Receive = Self>>: Sized {
    type Batch<'input>: Iterator<Item: bytes::TryRetain + 'input> + raw::Batch
    where
        W: 'input;
    type Cursor<'w, 'd>: raw::Cursor<'d> + hold::raw::Retain<'d> + 'w
    where
        W: 'w,
        'd: 'w;
    type Native<'w, 'd>: raw::Cursor<'d> + Into<Chunk<'w, 'd, W, mode::Disabled>> + 'w
    where
        W: 'w,
        'd: 'w;
    type Eof: recv::Capture<W>;
    type Reserve: reserve::Kind<W>;
    type Credit: mode::Credit;
    type Discard: discard::Policy;
    type Publication: publish::Policy;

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
        bytes: crate::Received<'d>,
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
        = option::IntoIter<&'input [u8]>
    where
        W: 'input;
    type Cursor<'w, 'd>
        = crate::Shared<'d>
    where
        W: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = crate::Received<'d>
    where
        W: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = reserve::Direct;
    type Credit = mode::Disabled;
    type Discard = D;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        (): (),
        bytes: &'input mut [u8],
        end: terminal::Both<'_, 'd, terminal::Error<'w, W>>,
    ) -> Self::Batch<'input>
    where
        W: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        let output = Some(&*bytes).into_iter();
        drop(end);
        output
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        (): (),
        bytes: crate::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, W>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        let output = Some(bytes);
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

impl<'w, 'd: 'w, W> From<crate::Received<'d>> for Chunk<'w, 'd, W, mode::Disabled>
where
    W: wire::Spec + 'w,
    W::Receive: Policy<W, Cursor<'w, 'd> = crate::Shared<'d>>,
{
    fn from(lease: crate::Received<'d>) -> Self {
        Self {
            inner: (lease.into(), ()),
        }
    }
}

// SAFETY: head selection, shared views and prefix consumption all delegate to inner.0.
unsafe impl<'w, 'd: 'w, W: wire::Spec + 'w> raw::Cursor<'d> for Chunk<'w, 'd, W, mode::Disabled> {
    fn head_len(&self) -> Result<Option<transfer::NonZero>, scope::Error> {
        raw::Cursor::head_len(&self.inner.0)
    }

    fn successor(&mut self) -> Result<Option<transfer::NonZero>, scope::Error> {
        raw::Cursor::successor(&mut self.inner.0)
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

    assert!(
        mem::size_of::<Chunk<'static, 'static, wire::Identity>>()
            == mem::size_of::<crate::Shared<'static>>()
    );
    assert!(
        mem::size_of::<Option<Chunk<'static, 'static, wire::Identity>>>()
            == mem::size_of::<Option<crate::Shared<'static>>>()
    );
};

impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> buffer::Residency for Chunk<'w, 'd, W, C> {
    fn resident(&self) -> usize {
        buffer::Residency::resident(&self.inner.0)
    }
}

// SAFETY: the view borrows the unchanged range of this chunk's original cursor.
unsafe impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> hold::raw::Retain<'d>
    for Chunk<'w, 'd, W, C>
{
    fn try_copy<T: From<storage::Owned<resident::Budget<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        place: &mut MaybeUninit<T>,
    ) -> Result<(), hold::Error> {
        let chunk = view.source();
        // SAFETY: the inner cursor exposes this view's unchanged range.
        let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, &chunk.inner.0) };
        <<W::Receive as Policy<W>>::Cursor<'w, 'd> as hold::raw::Retain<'d>>::try_copy(
            view, budget, place,
        )
    }

    fn try_retain<
        T: From<storage::Shared<hold::Owner<'d>>> + From<storage::Owned<resident::Budget<'d>>>,
    >(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        place: &mut MaybeUninit<T>,
    ) -> Result<(), hold::Error> {
        let chunk = view.source();
        // SAFETY: the inner cursor exposes this view's unchanged range.
        let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, &chunk.inner.0) };
        <<W::Receive as Policy<W>>::Cursor<'w, 'd> as hold::raw::Retain<'d>>::try_retain(
            view, budget, place,
        )
    }

    fn try_share<T: From<storage::Shared<hold::Owner<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        limit: usize,
        place: &mut MaybeUninit<T>,
    ) -> Result<bool, hold::Error> {
        let chunk = view.source();
        // SAFETY: the inner cursor exposes this view's unchanged range.
        let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, &chunk.inner.0) };
        <<W::Receive as Policy<W>>::Cursor<'w, 'd> as hold::raw::Retain<'d>>::try_share(
            view, budget, limit, place,
        )
    }
}

// SAFETY: the inner cursor retains the same exclusive source and admitted prefix.
unsafe impl<'w, 'd: 'w, W: wire::Spec + 'w, C: mode::Credit> buffer::raw::Consume
    for Chunk<'w, 'd, W, C>
{
    fn consume<const MAX: u32>(prefix: buffer::raw::Input<&mut Self, scope::Prefix<MAX>>) {
        let (chunk, end) = prefix.into_parts();
        // SAFETY: this projects the original owner's unchanged prefix to its inner field.
        <<W::Receive as Policy<W>>::Cursor<'w, 'd> as buffer::raw::Consume>::consume(unsafe {
            buffer::raw::Input::from_parts(&mut chunk.inner.0, end)
        });
    }
}
