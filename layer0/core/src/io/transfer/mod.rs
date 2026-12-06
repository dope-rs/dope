use dope_sys::memory;
pub use nonzero::NonZero;
use o3::{
    base::num::bounded,
    buffer::bytes::bounded::{MAX, Value},
};
pub use view::View;

/// Largest successful byte count representable by every backend completion.
pub const MAX_BYTES: usize = MAX;

mod nonzero;
pub mod progress;
mod sealed;
mod view;

/// A value which preserves one backend-representable byte-count proof.
pub trait Length {
    #[must_use]
    fn len(&self) -> Len;

    #[must_use]
    fn is_empty(&self) -> bool {
        self.len().is_zero()
    }
}

impl<T: AsRef<[u8]>> Length for Value<T> {
    fn len(&self) -> Len {
        Len(self.into())
    }
}

pub enum Extent {}

// SAFETY: both transfer proof types preserve one immutable ABI-bounded count.
unsafe impl memory::raw::Extent for Extent {
    type Length = Len;
    type Capacity = NonZero;
}

/// A byte count proven representable by every backend and completion ABI.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
#[repr(transparent)]
pub struct Len(bounded::raw::U32<0, { MAX_BYTES as u32 }>);

impl Len {
    pub const ZERO: Self = Self(bounded::raw::U32::clamp(0));
    pub const MAX: Self = Self(bounded::raw::U32::clamp(MAX_BYTES));

    /// A compile-time byte count proven representable by every backend.
    pub const fn fixed<const BYTES: usize>() -> Self {
        const { assert!(BYTES <= MAX_BYTES) };
        Self(bounded::raw::U32::clamp(BYTES))
    }

    pub(crate) const fn from_bound(bytes: bounded::raw::U32<0, { MAX_BYTES as u32 }>) -> Self {
        Self(bytes)
    }

    /// Consumes a fixed destination's count without checking its value again.
    pub const fn from_count<const MAX: usize>(bytes: bounded::Usize<MAX>) -> Self {
        Self(bytes.into_u32())
    }

    pub const fn from_nonzero(bytes: NonZero) -> Self {
        Self(sealed::widen(bytes))
    }

    pub const fn try_new(bytes: usize) -> Result<Self, bounded::Overflow<{ MAX_BYTES as u32 }>> {
        match bounded::raw::U32::try_usize(bytes) {
            Ok(bytes) => Ok(Self(bytes)),
            Err(error) => Err(error),
        }
    }

    /// Selects a byte prefix no longer than an already-proven limit.
    #[must_use]
    pub const fn prefix(bytes: usize, limit: Self) -> Self {
        Self(bounded::raw::U32::prefix(bytes, limit.0))
    }

    pub const fn checked_add(
        self,
        added: Self,
    ) -> Result<Self, bounded::Overflow<{ MAX_BYTES as u32 }>> {
        let actual = self.0.get() as usize + added.0.get() as usize;
        Self::try_new(actual)
    }

    /// Returns the positive remainder, or `None` when `used` exhausts it.
    #[must_use]
    pub const fn checked_sub(self, used: Self) -> Option<NonZero> {
        if self.0.get() <= used.0.get() {
            None
        } else {
            NonZero::new(self.abs_diff(used))
        }
    }

    #[must_use]
    pub const fn abs_diff(self, bytes: Self) -> Self {
        Self(self.0.abs_diff(bytes.0))
    }

    #[must_use]
    pub const fn min(self, bytes: Self) -> Self {
        if self.0.get() <= bytes.0.get() {
            self
        } else {
            bytes
        }
    }

    /// Classifies this exact count without treating zero as a failed conversion.
    #[must_use]
    pub const fn nonzero(self) -> Option<NonZero> {
        NonZero::new(self)
    }

    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.0.get() == 0
    }

    pub const fn is_greater(self, other: Self) -> bool {
        self.0.get() > other.0.get()
    }

    pub const fn is_at_least(self, other: Self) -> bool {
        self.0.get() >= other.0.get()
    }

    #[must_use]
    pub const fn into_raw(self) -> usize {
        self.0.get() as usize
    }
}

const _: () = {
    assert!(Len::prefix(MAX_BYTES + 1, Len::MAX).into_raw() == MAX_BYTES);
    assert!(matches!(
        Len::ZERO.checked_add(Len::MAX),
        Ok(value) if value.into_raw() == MAX_BYTES
    ));
    assert!(matches!(
        Len::MAX.checked_add(Len::fixed::<1>()),
        Err(cause) if cause.actual() == MAX_BYTES + 1
    ));
    assert!(Len::fixed::<1>().abs_diff(Len::fixed::<1>()).is_zero());
    assert!(Len::ZERO.abs_diff(Len::fixed::<1>()).into_raw() == 1);
    assert!(std::mem::size_of::<Len>() == std::mem::size_of::<u32>());
};

impl From<bounded::raw::U32<0, { MAX_BYTES as u32 }>> for Len {
    fn from(bytes: bounded::raw::U32<0, { MAX_BYTES as u32 }>) -> Self {
        Self(bytes)
    }
}
impl From<Len> for bounded::raw::U32<0, { MAX_BYTES as u32 }> {
    fn from(bytes: Len) -> Self {
        bytes.0
    }
}
