use crate::executor;
use std::pin::Pin;

mod flow;
mod sealed;
mod step;

pub use flow::Flow;
pub use sealed::install::Installed;
pub use step::Step;

pub mod raw;

/// The concrete coordination fields borrowed from one application step.
pub trait Fields<'step, 'd: 'step> {
    type View;
}

pub struct Loan<'step, 'd: 'step, D>(Pin<&'step mut D>, crate::LocalMarker<&'d ()>);

impl<'step, 'd, D> Loan<'step, 'd, D> {
    pub fn inspect(self) -> Pin<&'step D> {
        self.0.into_ref()
    }

    pub fn exclusive(self) -> Pin<&'step mut D>
    where
        D: executor::raw::App<'d, Access = D>,
    {
        self.0
    }
}

pub trait Project<'d>: executor::raw::App<'d> {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    fn project<'step>(owner: Loan<'step, 'd, Self>) -> Self::View<'step>
    where
        'd: 'step;
}
