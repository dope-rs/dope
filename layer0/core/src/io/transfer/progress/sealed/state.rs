use crate::io::transfer::{self, progress::Exceeded};
use o3::buffer::{self, segments::scatter};
use std::ops::ControlFlow;

/// Monotonic committed prefix of one bounded transfer.
pub struct State {
    limit: transfer::Len,
    remaining: transfer::Len,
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
        self.limit.abs_diff(self.remaining)
    }

    pub fn scatter<'a>(
        &mut self,
        cursor: &mut impl buffer::raw::Scatter<'a>,
    ) -> Option<buffer::raw::Chunk<'a, { transfer::MAX_BYTES }>> {
        let chunk = scatter::Take::new(cursor, self.remaining.into_raw()).next()?;
        let used = transfer::Len::from_count(chunk.len().into_count());
        self.remaining = self.remaining.abs_diff(used);
        Some(chunk)
    }

    /// A final completion retires the cursor without storing another suffix.
    pub fn try_advance(&mut self, bytes: transfer::Len) -> Result<ControlFlow<()>, Exceeded> {
        if bytes.is_zero() {
            return Ok(ControlFlow::Continue(()));
        }
        let next = self.try_extend(bytes)?;
        if next.is_empty() {
            return Ok(ControlFlow::Break(()));
        }
        self.remaining = next.remaining;
        Ok(ControlFlow::Continue(()))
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
