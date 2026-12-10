use crate::io::transfer::{self, progress::Exceeded, sealed};
use o3::buffer;

/// Monotonic committed prefix of one bounded transfer.
pub struct State {
    limit: transfer::Len,
    pub(in crate::io::transfer::progress) remaining: transfer::Len,
}

impl State {
    #[must_use]
    pub const fn new(limit: transfer::Len) -> Self {
        Self {
            limit,
            remaining: limit,
        }
    }

    /// Counts the nonempty prefix before `suffix` as consumed, when one exists.
    #[must_use]
    pub const fn from_tail(limit: transfer::Len, suffix: transfer::Len) -> Option<Self> {
        if limit.is_greater(suffix) {
            Some(Self {
                limit,
                remaining: suffix,
            })
        } else {
            None
        }
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.remaining.is_zero()
    }

    /// Returns the uncommitted suffix without discarding its backend bound.
    #[must_use]
    pub const fn left(&self) -> transfer::Len {
        self.remaining
    }

    #[must_use]
    pub const fn len(&self) -> transfer::Len {
        // SAFETY: construction and progress keep the suffix within the extent.
        unsafe { sealed::subtract(self.limit, self.remaining) }
    }

    pub fn scatter<'a>(
        &mut self,
        cursor: &mut impl buffer::raw::Scatter<'a>,
    ) -> Option<buffer::raw::Chunk<'a, { transfer::MAX_BYTES }>> {
        let cap = transfer::Len::prefix(cursor.remaining(), self.remaining).nonzero()?;
        // SAFETY: cap is within both the current cursor and the budget.
        Some(Self::take(unsafe {
            buffer::raw::Input::from_parts((self, cursor), cap)
        }))
    }

    /// The input retains a prefix admitted by both exclusive loans.
    pub fn take<'a, C: buffer::raw::Scatter<'a>>(
        input: buffer::raw::Input<(&mut Self, &mut C), transfer::NonZero>,
    ) -> buffer::raw::Chunk<'a, { transfer::MAX_BYTES }> {
        let ((state, cursor), cap) = input.into_parts();
        let chunk = unsafe { cursor.advance(cap.widen()) };
        let consumed = transfer::Len::from_count(chunk.len().into_count());
        // SAFETY: exact advancement consumed at most cap from this same budget.
        state.remaining = unsafe { sealed::subtract(state.remaining, consumed) };
        chunk
    }

    /// Prepares an exact extended state when the whole amount fits.
    pub fn try_extend(&self, amount: transfer::Len) -> Result<Self, Exceeded> {
        let left = self.remaining.checked_sub(amount).ok_or(Exceeded {
            requested: amount,
            available: self.remaining,
        })?;
        Ok(Self {
            remaining: left,
            ..*self
        })
    }
}

const _: () = assert!(size_of::<State>() == 2 * size_of::<u32>());
