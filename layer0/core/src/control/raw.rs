use std::pin::Pin;

use crate::executor;

/// # Safety
/// Issue views only from this exact installed root, bounded by its exclusive borrow.
pub unsafe trait Project<'d>: executor::raw::App<'d> {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    /// # Safety
    /// Borrow the installed root exclusively for this admitted control step.
    unsafe fn root<'step>(owner: Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}
