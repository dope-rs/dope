use std::convert::Infallible;

use o3::base::Either;
use o3::buffer::{
    self, hold,
    pool::{self, owners},
    resident,
    segments::{self, scatter},
    storage::{self, inline},
};

use crate::link::egress::data::{self, position, position::State as _};

/// # Safety
/// Shared access fixes bytes, length, and charge; `resume` yields the admitted suffix.
/// Offset zero admits empty payloads. `Position::default()` starts a new traversal.
pub unsafe trait Payload<'d> {
    type Position: position::State;

    type Cursor<'a>: buffer::raw::Scatter<'a>
    where
        Self: 'a;

    fn len(&self) -> usize;
    fn is_empty(&self) -> bool {
        self.len() == 0
    }
    fn charge(&self) -> hold::Charge;
    /// Returns the resident component of `charge()`.
    fn retained(&self) -> usize {
        self.charge().resident_bytes
    }

    /// # Safety
    /// The position was only used with this unchanged payload, and offset is
    /// strictly below its length, or zero for an empty payload.
    unsafe fn resume(
        &self,
        position: &mut Self::Position,
        offset: data::Offset,
    ) -> Self::Cursor<'_>;
}

/// # Safety
/// Bytes, charge, and metrics remain fixed while retained.
/// Moving preserves every byte's address, beyond `buffer::raw::Segment`'s contract.
pub unsafe trait StableOwner<'d>: AsRef<[u8]> + buffer::Residency {}

// SAFETY: Shared retains immutable backing or an immutable borrowed slice;
// moving its handle changes neither byte addresses nor its resident charge.
unsafe impl<'d> StableOwner<'d> for storage::Shared<resident::State<'d>> {}

// SAFETY: the shared allocation fixes its byte addresses and backing charge
// until the last owner releases it; shared access cannot change its extent.
unsafe impl<'d> StableOwner<'d> for storage::Shared {}

// SAFETY: this cursor owns its pool allocation. Moving the handle preserves
// that allocation; shared access fixes its initialized suffix and charge.
unsafe impl<'d, L> StableOwner<'d> for pool::Cursor<L> where owners::Plain<L>: buffer::raw::Backing {}

/// # Safety
/// Shared access fixes the complete slice and its retained allocation charge.
/// Cursors retain that borrow; moving the owner may change its byte addresses.
pub unsafe trait Contiguous<'d>: AsRef<[u8]> + buffer::Residency {}

// SAFETY: a shared borrow fixes the initialized inline prefix and capacity.
unsafe impl<'d, const N: usize> Contiguous<'d> for inline::Bytes<N, u16> {}

// SAFETY: shared owners keep their bytes and exact allocation charge immutable.
unsafe impl<'d> Contiguous<'d> for storage::Shared<resident::State<'d>> {}
unsafe impl<'d> Contiguous<'d> for storage::Shared {}
unsafe impl<'d, L> Contiguous<'d> for pool::Cursor<L> where owners::Plain<L>: buffer::raw::Backing {}
// SAFETY: shared access fixes the owned span's initialized prefix and slot charge.
unsafe impl<'d> Contiguous<'d> for pool::Span {}

// SAFETY: a shared borrow fixes the slice extent, and `Residency::resident`
// reports zero because a borrowed slice retains no backing allocation.
unsafe impl<'d, 'a: 'd> Contiguous<'d> for &'a [u8] {}

// SAFETY: the owner contract fixes one contiguous slice and charge for every
// borrow. The resumed suffix borrows that same slice.
unsafe impl<'d, T: Contiguous<'d>> Payload<'d> for T {
    type Position = ();
    type Cursor<'a>
        = &'a [u8]
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.as_ref().len()
    }

    /// Borrowed and static owners have zero retained allocation charge.
    fn charge(&self) -> hold::Charge {
        let resident = self.resident();
        if resident == 0 {
            hold::Charge::from_commit(0, 0, 0)
        } else {
            hold::Charge::from_commit(self.as_ref().len(), resident, 1)
        }
    }

    unsafe fn resume(&self, _: &mut Self::Position, offset: data::Offset) -> Self::Cursor<'_> {
        // SAFETY: resume requires an offset within this unchanged payload;
        // Contiguous fixes the slice length for the complete shared borrow.
        unsafe { self.as_ref().get_unchecked(offset.get()..) }
    }
}

// SAFETY: no value or cursor can be produced from this uninhabited payload.
unsafe impl<'d> Payload<'d> for Infallible {
    type Position = ();
    type Cursor<'a>
        = &'a [u8]
    where
        Self: 'a;

    fn len(&self) -> usize {
        match *self {}
    }
    fn charge(&self) -> hold::Charge {
        match *self {}
    }

    unsafe fn resume(&self, _: &mut (), _: data::Offset) -> Self::Cursor<'_> {
        match *self {}
    }
}

// SAFETY: Data fixes its owners, logical ranges, and charge during this borrow.
// Cursors borrow bytes from the same retained Data, including inline storage.
unsafe impl<'source: 'd, 'd, I: Copy, R: Copy> Payload<'d> for segments::raw::Data<'source, I, R> {
    type Position = (scatter::raw::Position, ());
    type Cursor<'a>
        = <Self as buffer::raw::Chunks>::Cursor<'a>
    where
        Self: 'a;

    fn len(&self) -> usize {
        segments::raw::Data::len(self).get()
    }

    fn charge(&self) -> hold::Charge {
        segments::raw::Data::charge(self)
    }

    fn retained(&self) -> usize {
        buffer::Residency::resident(self)
    }

    unsafe fn resume(
        &self,
        position: &mut Self::Position,
        offset: data::Offset,
    ) -> Self::Cursor<'_> {
        // SAFETY: the retained Data and saved position are unchanged; the
        // admitted offset is inside that same logical byte sequence.
        unsafe { segments::raw::Data::resume(self, &mut position.0, offset.get()) }
    }
}

// SAFETY: The retained variant or tag preserves the original payload and its exact cursor contract.
unsafe impl<'d, A: data::raw::Payload<'d>, B: data::raw::Payload<'d>> data::raw::Payload<'d>
    for Either<A, B>
{
    type Position = <A::Position as position::State>::Join<B::Position>;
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

    fn charge(&self) -> hold::Charge {
        match self {
            Self::Left(value) => value.charge(),
            Self::Right(value) => value.charge(),
        }
    }

    fn retained(&self) -> usize {
        match self {
            Self::Left(value) => value.retained(),
            Self::Right(value) => value.retained(),
        }
    }

    unsafe fn resume(
        &self,
        position: &mut Self::Position,
        offset: data::Offset,
    ) -> Self::Cursor<'_> {
        // SAFETY: shared access preserves this exact variant and its owner.
        match self {
            Self::Left(value) => Either::Left(unsafe {
                value.resume(A::Position::left::<B::Position>(position), offset)
            }),
            Self::Right(value) => Either::Right(unsafe {
                value.resume(A::Position::right::<B::Position>(position), offset)
            }),
        }
    }
}
