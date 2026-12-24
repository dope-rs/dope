use std::{cell, num};

const KEEPS: usize = 1 << (usize::BITS - 1);

thread_local! {
    static NEXT: cell::Cell<num::NonZeroUsize> = const { cell::Cell::new(num::NonZeroUsize::MIN) };
    static KEPT: cell::Cell<num::NonZeroUsize> =
        const { cell::Cell::new(num::NonZeroUsize::MIN.saturating_add(KEEPS - 1)) };
}

/// unique per thread for a fiber or a question; the even address for a place
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Number(num::NonZeroUsize);

impl Number {
    /// always odd
    pub(crate) fn next() -> Self {
        let next = NEXT.get();
        NEXT.set(next.saturating_add(2));
        Self(next)
    }

    /// for a question with an effect
    pub(crate) fn kept() -> Self {
        let next = KEPT.get();
        KEPT.set(next.saturating_add(1));
        Self(next)
    }

    pub(crate) const fn is_kept(self) -> bool {
        self.0.get() >= KEEPS
    }

    pub(crate) fn of<T>(place: &T) -> Self {
        use std::ptr::NonNull;
        Self(NonNull::from(place).addr())
    }

    pub(crate) const fn frame<'l>(self) -> &'l mut crate::Frame {
        const {
            assert!(size_of::<crate::Frame>() == 0);
            assert!(align_of::<crate::Frame>() == 1);
        }
        // SAFETY: an address other than zero for a type without size
        unsafe {
            use std::ptr::without_provenance_mut;
            &mut *without_provenance_mut(self.0.get())
        }
    }
}
