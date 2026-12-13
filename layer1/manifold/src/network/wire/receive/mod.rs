use crate::network::conn::slot::recv;
use dope_core::driver::receive::Target;
use o3::buffer::{self, bytes, hold, storage::provided};
use std::{array, marker, num::NonZero, option};

use dope_core::{
    driver::{receive::credit, route::Identity},
    io::transfer,
};
use o3::buffer::write::consume::{self, scope};

use crate::network::wire::{self, receive, terminal};

pub mod discard;
pub mod eof;
pub mod mode;
pub mod publish;
pub mod reserve;
pub mod scoped;
mod sealed;
pub(crate) use sealed::Sealed;

pub trait Batch: ExactSizeIterator + Sealed {
    const MAX_ITEMS: NonZero<usize>;
}

impl<T> Batch for option::IntoIter<T> {
    const MAX_ITEMS: NonZero<usize> = NonZero::<usize>::MIN;
}

impl<T, const N: usize> Batch for array::IntoIter<T, N> {
    const MAX_ITEMS: NonZero<usize> = {
        assert!(N > 0 && N <= 32);
        NonZero::<usize>::MIN.saturating_add(N - 1)
    };
}

pub trait Cursor<'d>: consume::Consume + buffer::raw::Consume + transfer::Length + Sized {
    fn select(&mut self) -> Result<Option<hold::raw::Selected<'_, Self>>, scope::Error> {
        hold::raw::Selected::try_new(self)
    }

    fn successor(&mut self) -> Result<Option<hold::raw::Selected<'_, Self>>, scope::Error> {
        Ok(None)
    }
}

impl<'d, A: provided::raw::Bill> Cursor<'d> for crate::Shared<'d, A> {
    fn select(&mut self) -> Result<Option<hold::raw::Selected<'_, Self>>, scope::Error> {
        Ok(hold::raw::Selected::bounded(self))
    }
}

impl<'d, A: provided::raw::Bill> Cursor<'d> for hold::raw::Staged<'_, 'd, A> {
    fn select(&mut self) -> Result<Option<hold::raw::Selected<'_, Self>>, scope::Error> {
        Ok(self.select())
    }

    fn successor(&mut self) -> Result<Option<hold::raw::Selected<'_, Self>>, scope::Error> {
        Ok(self.successor())
    }
}

pub struct Pair<'a, T> {
    pub owned: Option<T>,
    pub plain: Option<&'a [u8]>,
}

impl<'a, T> Iterator for Pair<'a, T> {
    type Item = bytes::Source<'a, T>;

    fn next(&mut self) -> Option<Self::Item> {
        if let Some(owned) = self.owned.take() {
            return Some(bytes::Source::Owned(owned));
        }
        self.plain.take().map(bytes::Source::Borrowed)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = usize::from(self.owned.is_some()) + usize::from(self.plain.is_some());
        (len, Some(len))
    }
}

impl<T> ExactSizeIterator for Pair<'_, T> {}
impl<T> Sealed for Pair<'_, T> {}
impl<T> Batch for Pair<'_, T> {
    const MAX_ITEMS: NonZero<usize> = NonZero::<usize>::MIN.saturating_add(1);
}

pub trait Source<'w, 'd: 'w> {
    type Billed<A: provided::raw::Bill + 'w>: Cursor<'d>
        + hold::raw::Retain<'d, Payer = A::Payer>
        + 'w;

    fn bill<A: provided::raw::Bill + 'w, G>(self, guard: G) -> (Self::Billed<A>, G);
}

impl<'w, 'd: 'w> Source<'w, 'd> for crate::Shared<'d, provided::raw::Open> {
    type Billed<A: provided::raw::Bill + 'w> = crate::Shared<'d, A>;

    fn bill<A: provided::raw::Bill + 'w, G>(self, guard: G) -> (Self::Billed<A>, G) {
        (self.bill(), guard)
    }
}

impl<'w, 'd: 'w> Source<'w, 'd> for hold::raw::Staged<'w, 'd> {
    type Billed<A: provided::raw::Bill + 'w> = hold::raw::Staged<'w, 'd, A>;

    fn bill<A: provided::raw::Bill + 'w, G>(self, guard: G) -> (Self::Billed<A>, G) {
        (self.bill(), guard)
    }
}

/// Receive conversion selected by the wire.
pub trait Policy<W: wire::Spec<Receive = Self>>: Sized {
    /// Native conversion leaves application observations unchanged during direct delivery.
    const PRESERVES_RECEIPT: bool = false;

    type Batch<'input>: Iterator<Item: bytes::TryRetain + 'input> + Batch
    where
        W: 'input;
    type Cursor<'w, 'd>: Source<'w, 'd, Billed<provided::raw::Open> = Self::Cursor<'w, 'd>>
    where
        W: 'w,
        'd: 'w;
    type Native<'w, 'd>: Into<Chunk<'w, 'd, W, provided::raw::Open, mode::Disabled>> + 'w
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
        end: terminal::Both<'_, 'd, terminal::Error<'w, W>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        W: 'w,
        'd: 'w,
        'w: 'a + 'input;

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        txn: <Self::Reserve as reserve::Kind<W>>::Transaction<'a, 'w, 'd, ID>,
        bytes: crate::Received<'d>,
        end: terminal::Both<'_, 'd, terminal::Error<'w, W>, impl Target<'d>>,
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
    const PRESERVES_RECEIPT: bool = true;

    type Batch<'input>
        = option::IntoIter<&'input [u8]>
    where
        W: 'input;
    type Cursor<'w, 'd>
        = crate::Shared<'d, provided::raw::Open>
    where
        W: 'w,
        'd: 'w;
    type Native<'w, 'd>
        = crate::Received<'d>
    where
        W: 'w,
        'd: 'w;
    type Eof = eof::Clean;
    type Reserve = ();
    type Credit = mode::Disabled;
    type Discard = D;
    type Publication = publish::Raw;

    fn process<'a, 'input, 'w, 'd, ID: Identity + 'w>(
        _: &'a mut W::Connection<'w, ID>,
        bytes: &'input mut [u8],
        _: terminal::Both<'_, 'd, terminal::Error<'w, W>, impl Target<'d>>,
    ) -> Self::Batch<'input>
    where
        W: 'w,
        'd: 'w,
        'w: 'a + 'input,
    {
        Some(&*bytes).into_iter()
    }

    fn read_lease<'a, 'w, 'd, ID: Identity + 'w>(
        _: &'a mut W::Connection<'w, ID>,
        bytes: crate::Received<'d>,
        _: terminal::Both<'_, 'd, terminal::Error<'w, W>, impl Target<'d>>,
    ) -> Option<Self::Native<'w, 'd>>
    where
        W: 'w,
        'd: 'w,
        'w: 'a,
    {
        Some(bytes)
    }
}

type Billed<'w, 'd, W, A> =
    <<<W as wire::Spec>::Receive as Policy<W>>::Cursor<'w, 'd> as Source<'w, 'd>>::Billed<A>;

/// A wire cursor and its statically selected receive-credit obligation.
#[repr(transparent)]
pub struct Chunk<
    'w,
    'd: 'w,
    W: wire::Spec + 'w,
    A: provided::raw::Bill + 'w,
    C: mode::Credit = <<W as wire::Spec>::Receive as receive::Policy<W>>::Credit,
> {
    inner: (Billed<'w, 'd, W, A>, C::Guard<'d>),
}

impl<'w, 'd, W: wire::Spec + 'w, A: provided::raw::Bill + 'w, C: mode::Credit>
    Chunk<'w, 'd, W, A, C>
{
    pub fn into_source(self) -> hold::raw::Guarded<Billed<'w, 'd, W, A>, C::Guard<'d>> {
        hold::raw::Guarded::new(self.inner.0, self.inner.1)
    }

    pub fn view(&self) -> buffer::View<'_, Billed<'w, 'd, W, A>> {
        buffer::View::new(&self.inner.0)
    }
}

impl<'w, 'd, W: wire::Spec + 'w, A: provided::raw::Bill + 'w> Chunk<'w, 'd, W, A, mode::Disabled> {
    pub fn from_raw(inner: Billed<'w, 'd, W, A>) -> Self {
        Self { inner: (inner, ()) }
    }
}

impl<'w, 'd, W: wire::Spec + 'w, C: mode::Credit> Chunk<'w, 'd, W, provided::raw::Open, C> {
    pub fn bill<A: provided::raw::Bill + 'w>(self) -> Chunk<'w, 'd, W, A, C> {
        Chunk {
            inner: self.inner.0.bill::<A, _>(self.inner.1),
        }
    }
}

impl<'w, 'd, W> From<crate::Received<'d>> for Chunk<'w, 'd, W, provided::raw::Open, mode::Disabled>
where
    W: wire::Spec + 'w,
    W::Receive: Policy<W, Cursor<'w, 'd> = crate::Shared<'d, provided::raw::Open>>,
{
    fn from(lease: crate::Received<'d>) -> Self {
        use o3::buffer::raw::Freeze as _;
        Self {
            inner: (lease.freeze(), ()),
        }
    }
}

impl<'w, 'd, W: wire::Spec + 'w, A: provided::raw::Bill + 'w> Chunk<'w, 'd, W, A, mode::Disabled>
where
    W::Receive: receive::Policy<W, Credit = mode::Enabled>,
{
    pub(crate) fn retain(self, credit: credit::Return<'d>) -> Chunk<'w, 'd, W, A, mode::Enabled> {
        Chunk {
            inner: (self.inner.0, credit),
        }
    }
}

impl<'w, W: wire::Spec + 'w, A: provided::raw::Bill + 'w, C: mode::Credit> transfer::Length
    for Chunk<'w, '_, W, A, C>
{
    fn len(&self) -> transfer::Len {
        self.inner.0.len()
    }
}

impl<'w, W: wire::Spec + 'w, A: provided::raw::Bill + 'w, C: mode::Credit> AsRef<[u8]>
    for Chunk<'w, '_, W, A, C>
{
    fn as_ref(&self) -> &[u8] {
        self.inner.0.as_ref()
    }
}

impl<'w, W: wire::Spec + 'w, A: provided::raw::Bill + 'w, C: mode::Credit> consume::Consume
    for Chunk<'w, '_, W, A, C>
{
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
        mem::size_of::<Chunk<'_, '_, wire::Identity, provided::raw::Open>>()
            == mem::size_of::<crate::Shared<'_, provided::raw::Open>>()
    );
    assert!(
        mem::size_of::<Option<Chunk<'_, '_, wire::Identity, provided::raw::Open>>>()
            == mem::size_of::<Option<crate::Shared<'_, provided::raw::Open>>>()
    );
    assert!(
        mem::size_of::<Chunk<'_, '_, wire::Identity, provided::raw::Paid<((), ())>>>()
            == mem::size_of::<crate::Shared<'_, provided::raw::Open>>()
    );
};

impl<'w, W: wire::Spec + 'w, A: provided::raw::Bill + 'w, C: mode::Credit> buffer::Residency
    for Chunk<'w, '_, W, A, C>
{
    fn resident(&self) -> usize {
        buffer::Residency::resident(&self.inner.0)
    }
}
