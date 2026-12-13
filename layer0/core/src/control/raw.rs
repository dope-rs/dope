use std::{marker::PhantomData, pin::Pin};

use crate::{control, executor};

pub trait Project<'d>: control::Project<'d> {
    /// # Safety
    /// Issue views only from this exact installed root, bounded by its exclusive borrow.
    unsafe fn root<'step>(owner: control::Loan<'step, 'd, Self>) -> Pin<&'step mut Self>
    where
        Self: executor::raw::App<'d, Access = ()>,
    {
        owner.0
    }

    /// # Safety
    /// Borrow the installed root exclusively for this admitted control step.
    unsafe fn child<'step>(owner: Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step,
    {
        Self::project(control::Loan(owner, PhantomData))
    }
}

impl<'d, D: control::Project<'d>> Project<'d> for D {}
