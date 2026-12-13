use std::{marker::PhantomData, pin::Pin};

use crate::{control, executor};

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

unsafe impl<'d, T: control::Project<'d>> Project<'d> for T {
    type View<'step>
        = T::View<'step>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        T::project(control::Loan(owner, PhantomData))
    }
}
