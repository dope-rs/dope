use dope_core::io::transfer;
use o3::{
    base::Either,
    buffer::{
        self, Residency, hold,
        pool::{self, owners},
        resident,
        segments::{self, scatter},
        storage::{self, inline},
    },
    mem::{self, lease},
};
use std::{convert::Infallible, mem::MaybeUninit};

use crate::link::egress::{Charge, ResidentSize, WireBytes};
mod content;
pub use content::Content;
mod sealed;
pub(crate) use sealed::Sealed;
pub mod pair;

/// Absolute byte position within one logical payload.
#[derive(Clone, Copy, Eq, PartialEq, PartialOrd, Ord)]
#[repr(transparent)]
pub struct Offset(usize);

/// Position relative to one payload span.
pub enum Split {
    /// The position lies within the span.
    Before(Offset),
    /// The position lies at or beyond the end of the span.
    After(Offset),
}

impl Offset {
    pub const ZERO: Self = Self(0);

    /// Starts an offset from a transfer length already bounded by the wire.
    pub const fn from_len(bytes: transfer::Len) -> Self {
        Self(bytes.into_raw())
    }

    pub const fn get(self) -> usize {
        self.0
    }

    pub fn split_prefix(self, prefix: &[u8]) -> (&[u8], Self) {
        match prefix.get(self.0..) {
            Some(rest) => (rest, Self::ZERO),
            None => (&[], Self(self.0 - prefix.len())),
        }
    }

    pub const fn split_at(self, at: usize) -> Split {
        if self.0 < at {
            Split::Before(self)
        } else {
            Split::After(Self(self.0 - at))
        }
    }
}

const _: () = assert!(std::mem::size_of::<Offset>() == std::mem::size_of::<usize>());

const _: () = assert!(std::mem::size_of::<inline::Bytes<514, u16>>() == 516);

pub struct Frame<R: mem::Return>(mem::Lease<R, lease::Open>);

impl<R: mem::Return> Frame<R> {
    pub const fn new(item: R::Item, sink: R) -> Self {
        Self(mem::Lease::open(sink, item))
    }

    pub fn item(&self) -> &R::Item {
        self.0.item()
    }

    pub fn item_mut(&mut self) -> &mut R::Item {
        self.0.item_mut()
    }

    pub fn sink(&self) -> &R {
        self.0.sink()
    }
}

impl<R: mem::Return> AsRef<[u8]> for Frame<R>
where
    R::Item: AsRef<[u8]>,
{
    fn as_ref(&self) -> &[u8] {
        self.item().as_ref()
    }
}

impl<R: mem::Return> Residency for Frame<R>
where
    R::Item: Residency,
{
    fn resident(&self) -> usize {
        self.item().resident()
    }
}

impl<'d, R: mem::Return> Contiguous<'d> for Frame<R> where R::Item: Contiguous<'d> {}
impl<'d, R: mem::Return> Sealed<'d> for Frame<R> where R::Item: Contiguous<'d> {}
impl<'d, R: mem::Return> StableOwner<'d> for Frame<R> where R::Item: StableOwner<'d> {}

pub enum Body<'d, B> {
    Owned(B),
    Borrowed(&'d [u8]),
}

impl<B: AsRef<[u8]>> AsRef<[u8]> for Body<'_, B> {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Owned(bytes) => bytes.as_ref(),
            Self::Borrowed(bytes) => bytes,
        }
    }
}

impl<B: Residency> Residency for Body<'_, B> {
    fn resident(&self) -> usize {
        match self {
            Self::Owned(bytes) => bytes.resident(),
            Self::Borrowed(_) => 0,
        }
    }
}

impl<'d, B: Contiguous<'d>> Sealed<'d> for Body<'d, B> {}

impl<'d, B: Contiguous<'d>> Contiguous<'d> for Body<'d, B> {}

pub trait Contiguous<'d>: Sealed<'d> + AsRef<[u8]> + Residency {}
impl<'d, const N: usize> Contiguous<'d> for inline::Bytes<N, u16> {}
impl<'d, 'a: 'd> Contiguous<'d> for &'a [u8] {}

impl<'d> Contiguous<'d> for storage::Shared {}

impl<'d> Contiguous<'d> for storage::Shared<resident::State<'d>> {}

impl<'d> Contiguous<'d> for scatter::Backing<'d> {}

impl<'d, L> Contiguous<'d> for pool::Cursor<L> where owners::Plain<L>: buffer::raw::Backing {}

impl<'d, L, S> Contiguous<'d> for pool::Span<owners::Plain<L>, pool::Owned, S> where
    owners::Plain<L>: buffer::raw::Backing
{
}

impl<'d, B: Contiguous<'d>, K> Contiguous<'d> for storage::Tagged<B, K> {}

pub trait StableOwner<'d>: Contiguous<'d> {}

impl<'d> StableOwner<'d> for storage::Shared {}
impl<'d> StableOwner<'d> for storage::Shared<resident::State<'d>> {}
impl<'d> StableOwner<'d> for scatter::Backing<'d> {}
impl<'d, L> StableOwner<'d> for pool::Cursor<L> where owners::Plain<L>: buffer::raw::Backing {}
impl<'d, L, S> StableOwner<'d> for pool::Span<owners::Plain<L>, pool::Owned, S> where
    owners::Plain<L>: buffer::raw::Backing
{
}

impl<'d, B: StableOwner<'d>, K> StableOwner<'d> for storage::Tagged<B, K> {}

pub trait Payload<'d>: Sealed<'d> {
    type Cursor<'a>: buffer::raw::Scatter<'a>
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.measure::<true>().0
    }
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge);
    fn extent<const WIRE: bool>(&self) -> Charge {
        let (wire, charge) = self.measure::<WIRE>();
        Charge::new(WireBytes::new(wire), ResidentSize::new(charge.resident))
    }

    fn retained(&self) -> usize {
        self.extent::<false>().resident().get()
    }

    fn resume(&self, offset: Offset) -> Option<Self::Cursor<'_>>;
}

impl<'d, T: Contiguous<'d>> Payload<'d> for T {
    type Cursor<'a>
        = &'a [u8]
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.as_ref().len()
    }

    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge) {
        let resident = self.resident();
        let len = if WIRE || resident != 0 { self.len() } else { 0 };
        let charge = if resident == 0 {
            hold::Charge::default()
        } else {
            hold::Charge::from_commit(len, resident, 1)
        };
        (if WIRE { len } else { 0 }, charge)
    }

    fn extent<const WIRE: bool>(&self) -> Charge {
        let wire = if WIRE { self.len() } else { 0 };
        Charge::new(WireBytes::new(wire), ResidentSize::new(self.resident()))
    }

    fn resume(&self, offset: Offset) -> Option<Self::Cursor<'_>> {
        self.as_ref().get(offset.get()..)
    }
}

impl<'d> Payload<'d> for Infallible {
    type Cursor<'a>
        = &'a [u8]
    where
        Self: 'a;

    fn len(&self) -> usize {
        match *self {}
    }
    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge) {
        match *self {}
    }

    fn resume(&self, _: Offset) -> Option<Self::Cursor<'_>> {
        match *self {}
    }
}

impl<'source: 'd, 'd, I: Copy, R: Copy> Payload<'d> for scatter::raw::Retained<'source, I, R> {
    type Cursor<'a>
        = segments::raw::Cursor<'a, 'source, R>
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.data().len().get()
    }

    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge) {
        let wire = if WIRE { self.data().len().get() } else { 0 };
        (wire, *self.data().write_charge(&mut MaybeUninit::uninit()))
    }

    fn extent<const WIRE: bool>(&self) -> Charge {
        let wire = if WIRE { Payload::len(self) } else { 0 };
        Charge::new(
            WireBytes::new(wire),
            ResidentSize::new(self.data().resident()),
        )
    }

    fn resume(&self, offset: Offset) -> Option<Self::Cursor<'_>> {
        self.cursor(offset.0)
    }
}

impl<'d, A: Payload<'d>, B: Payload<'d>> Payload<'d> for Either<A, B> {
    type Cursor<'a>
        = Either<A::Cursor<'a>, B::Cursor<'a>>
    where
        Self: 'a;

    fn len(&self) -> usize {
        match self {
            Self::Left(value) => value.len(),
            Self::Right(value) => value.len(),
        }
    }

    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge) {
        match self {
            Self::Left(value) => value.measure::<WIRE>(),
            Self::Right(value) => value.measure::<WIRE>(),
        }
    }

    fn extent<const WIRE: bool>(&self) -> Charge {
        match self {
            Self::Left(value) => value.extent::<WIRE>(),
            Self::Right(value) => value.extent::<WIRE>(),
        }
    }

    fn resume(&self, offset: Offset) -> Option<Self::Cursor<'_>> {
        match self {
            Self::Left(value) => value.resume(offset).map(Either::Left),
            Self::Right(value) => value.resume(offset).map(Either::Right),
        }
    }
}

impl<'d, B: scatter::Stable, const N: usize> Payload<'d> for scatter::Stripes<B, N> {
    type Cursor<'a>
        = scatter::StripeCursor<'a, B, N, { u16::MAX as usize }>
    where
        Self: 'a;

    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge) {
        (if WIRE { self.len() } else { 0 }, self.charge())
    }

    fn resume(&self, offset: Offset) -> Option<Self::Cursor<'_>> {
        self.cursor(offset.0)
    }
}

impl<'d, const P: usize, const S: usize, const E: usize> Payload<'d>
    for scatter::ChargedParts<'d, P, S, E>
{
    type Cursor<'a>
        = scatter::PartsCursor<'a, 'd, P, S>
    where
        Self: 'a;

    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge) {
        let charge = self.charge();
        (if WIRE { charge.logical } else { 0 }, charge)
    }

    fn resume(&self, offset: Offset) -> Option<Self::Cursor<'_>> {
        self.cursor(offset.0)
    }
}
