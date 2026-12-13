use crate::executor::root;

/// Consuming startup transition that cannot be polled after completion.
#[must_use]
pub enum Poll<R, T> {
    Pending(R),
    Ready(T),
}

/// Startup control flow with no I/O submission or arbitrary ready-slot authority.
pub trait Root<'d>: Sized {
    type Output;
    fn poll(self, budget: root::Budget<'_, 'd>) -> Poll<Self, Self::Output>;
}
