mod flow;
mod step;

pub use flow::Flow;
pub use step::Step;

/// # Safety
/// Issue views only from this exact installed root, bounded by its exclusive borrow.
pub unsafe trait Control<'d>: crate::executor::raw::App<'d> {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: std::pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}

/// The concrete coordination fields borrowed from one application step.
pub trait Fields<'step, 'd: 'step> {
    type View;
}
