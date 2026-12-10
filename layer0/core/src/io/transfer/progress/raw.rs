use crate::io::transfer::{self, progress::State, sealed};
use std::ops::ControlFlow;

#[repr(transparent)]
pub struct Confirmed(transfer::Len);

impl Confirmed {
    pub fn within(bytes: transfer::Len, limit: transfer::Len) -> Option<(Self, transfer::Len)> {
        let left = limit.checked_sub(bytes)?;
        Some((Self(bytes), left))
    }

    /// # Safety
    /// This count was admitted against a nonempty prefix of this unchanged cursor.
    pub unsafe fn advance(self, state: &mut State) -> ControlFlow<()> {
        if self.0.is_zero() {
            return ControlFlow::Continue(());
        }
        // SAFETY: the completed prefix is within the original bounded extent.
        let left = unsafe { sealed::subtract(state.remaining, self.0) };
        if left.is_zero() {
            return ControlFlow::Break(());
        }
        state.remaining = left;
        ControlFlow::Continue(())
    }
}
