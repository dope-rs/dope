use crate::link::egress::{
    Charge, ResidentSize, WireBytes,
    data::{Offset, Payload, Sealed},
};
use o3::{
    base::Either,
    buffer::{
        self, Residency, hold,
        pool::{self, owners},
        resident,
        segments::{self, scatter},
        storage::{self, NonEmpty, Shared},
    },
};
use std::convert::Infallible;

pub enum Content<'d, S = Infallible, L = pool::Layout>
where
    owners::Plain<L>: buffer::raw::Backing,
{
    Owned(NonEmpty<Vec<u8>>),
    Allocated(NonEmpty<storage::Owned>),
    Complete(storage::Exact),
    Retained(scatter::raw::Retained<'d>),
    Frozen(pool::Span<owners::Plain<L>, pool::Owned, pool::Frozen>),
    Fixed(&'d [u8]),
    Stream(S),
}

impl<'d, S, L> From<NonEmpty<Vec<u8>>> for Content<'d, S, L>
where
    owners::Plain<L>: buffer::raw::Backing,
{
    fn from(bytes: NonEmpty<Vec<u8>>) -> Self {
        Self::Owned(bytes)
    }
}

impl<'d, S, L> From<NonEmpty<storage::Owned>> for Content<'d, S, L>
where
    owners::Plain<L>: buffer::raw::Backing,
{
    fn from(bytes: NonEmpty<storage::Owned>) -> Self {
        Self::Allocated(bytes)
    }
}

impl<'d, S, L> From<storage::Exact> for Content<'d, S, L>
where
    owners::Plain<L>: buffer::raw::Backing,
{
    fn from(bytes: storage::Exact) -> Self {
        Self::Complete(bytes)
    }
}

impl<'d, S, L> From<pool::Span<owners::Plain<L>, pool::Owned, pool::Frozen>> for Content<'d, S, L>
where
    owners::Plain<L>: buffer::raw::Backing,
{
    fn from(bytes: pool::Span<owners::Plain<L>, pool::Owned, pool::Frozen>) -> Self {
        Self::Frozen(bytes)
    }
}

impl<'d, S, L> From<&'d [u8]> for Content<'d, S, L>
where
    owners::Plain<L>: buffer::raw::Backing,
{
    fn from(bytes: &'d [u8]) -> Self {
        Self::Fixed(bytes)
    }
}

impl<'d, S, L> From<NonEmpty<Shared>> for Content<'d, S, L>
where
    owners::Plain<L>: buffer::raw::Backing,
{
    fn from(bytes: NonEmpty<Shared>) -> Self {
        Self::Retained(
            segments::raw::Data::from(NonEmpty::<Shared<resident::State<'d>>>::from(bytes)).into(),
        )
    }
}

impl<'d, S, L> From<segments::raw::Data<'d>> for Content<'d, S, L>
where
    owners::Plain<L>: buffer::raw::Backing,
{
    fn from(bytes: segments::raw::Data<'d>) -> Self {
        Self::Retained(bytes.into())
    }
}

impl<'d, S, L> From<segments::raw::Data<'d, (), Infallible>> for Content<'d, S, L>
where
    owners::Plain<L>: buffer::raw::Backing,
{
    fn from(bytes: segments::raw::Data<'d, (), Infallible>) -> Self {
        Self::Retained(segments::raw::Data::from(bytes).into())
    }
}

impl<'d, S: Payload<'d>, L> Sealed<'d> for Content<'d, S, L> where
    owners::Plain<L>: buffer::raw::Backing
{
}

impl<'d, S: Payload<'d>, L> Payload<'d> for Content<'d, S, L>
where
    owners::Plain<L>: buffer::raw::Backing,
{
    type Cursor<'a>
        = Either<&'a [u8], Either<segments::raw::Cursor<'a, 'd>, S::Cursor<'a>>>
    where
        Self: 'a;

    fn len(&self) -> usize {
        match self {
            Self::Owned(bytes) => bytes.len().get(),
            Self::Allocated(bytes) => bytes.len().get(),
            Self::Complete(bytes) => bytes.as_ref().len(),
            Self::Retained(bytes) => bytes.len(),
            Self::Frozen(bytes) => bytes.as_ref().len(),
            Self::Fixed(bytes) => bytes.len(),
            Self::Stream(bytes) => bytes.len(),
        }
    }

    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge) {
        let (len, resident) = match self {
            Self::Owned(bytes) => (bytes.len().get(), bytes.as_inner().capacity()),
            Self::Allocated(bytes) => (bytes.len().get(), bytes.as_inner().capacity()),
            Self::Complete(bytes) => {
                let len = bytes.as_ref().len();
                (len, len)
            }
            Self::Retained(bytes) => return bytes.measure::<WIRE>(),
            Self::Frozen(bytes) => (bytes.as_ref().len(), bytes.resident()),
            Self::Fixed(bytes) => {
                return (if WIRE { bytes.len() } else { 0 }, hold::Charge::default());
            }
            Self::Stream(bytes) => return bytes.measure::<WIRE>(),
        };
        (
            if WIRE { len } else { 0 },
            hold::Charge::from_owner(len, resident),
        )
    }

    fn extent<const WIRE: bool>(&self) -> Charge {
        let (len, resident) = match self {
            Self::Owned(bytes) => (bytes.len().get(), bytes.as_inner().capacity()),
            Self::Allocated(bytes) => (bytes.len().get(), bytes.as_inner().capacity()),
            Self::Complete(bytes) => {
                let len = bytes.as_ref().len();
                (len, len)
            }
            Self::Retained(bytes) => return bytes.extent::<WIRE>(),
            Self::Frozen(bytes) => (bytes.as_ref().len(), bytes.resident()),
            Self::Fixed(bytes) => (bytes.len(), 0),
            Self::Stream(bytes) => return bytes.extent::<WIRE>(),
        };
        Charge::new(
            WireBytes::new(if WIRE { len } else { 0 }),
            ResidentSize::new(resident),
        )
    }

    fn resume(&self, offset: Offset) -> Option<Self::Cursor<'_>> {
        let bytes: &[u8] = match self {
            Self::Owned(bytes) => bytes.as_ref(),
            Self::Allocated(bytes) => bytes.as_ref(),
            Self::Complete(bytes) => bytes.as_ref(),
            Self::Frozen(bytes) => bytes.as_ref(),
            Self::Fixed(bytes) => bytes,
            Self::Retained(bytes) => {
                return Some(Either::Right(Either::Left(bytes.resume(offset)?)));
            }
            Self::Stream(bytes) => {
                return Some(Either::Right(Either::Right(bytes.resume(offset)?)));
            }
        };
        bytes.get(offset.get()..).map(Either::Left)
    }
}
