use crate::{several, time};
use dope::timer;
use std::{pin, task};

#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an operation of a fiber",
    note = "mark an async function with #[fiber]; take the answer of a question as values with `.into_owned()`"
)]
#[must_use = "an operation does nothing unless it is awaited"]
pub trait Op: Sized {
    /// whether `first` is called at the `await`
    const EAGER: bool = false;

    type Output;
    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output>;

    /// an answer that needs no turn
    fn here(&mut self) -> Option<Self::Output> {
        None
    }

    /// a first poll at the `await`, `None` leaves it to `poll`
    fn first(&mut self, _: &mut crate::Turn<'_>) -> Option<task::Poll<Self::Output>> {
        None
    }

    /// the result when its time runs out
    fn late(self: pin::Pin<&mut Self>, _: &mut crate::Turn<'_>) -> time::Late<Self::Output> {
        time::Late::Unsent
    }

    /// whether it is seen through even if its waiter leaves
    fn is_kept(&self) -> bool {
        false
    }

    /// its answer within `limit`, else an error
    fn timeout(self, limit: impl Into<timer::Span>) -> time::Timeout<Self> {
        time::Timeout(self, time::Limit::span(limit.into()))
    }

    /// the same, up to a `time::Deadline`
    fn timeout_at(self, deadline: timer::Due) -> time::Timeout<Self> {
        time::Timeout(self, time::Limit::end(deadline))
    }

    /// the answer of the first to finish
    fn race<F: Op<Output = Self::Output>>(self, other: F) -> several::Race<Self, F> {
        several::Race(self.select(other))
    }

    /// the first `Ok`, or the last error
    fn race_ok<T, E, F: Op<Output = Self::Output>>(self, other: F) -> several::RaceOk<Self, F>
    where
        Self: Op<Output = Result<T, E>>,
    {
        several::RaceOk(Some(self), Some(other), false)
    }

    /// the first to finish of two
    fn select<F: crate::Await>(self, other: F) -> several::Select<Self, F> {
        several::Select(Some(self), Some(other))
    }

    /// its answer, if it is ready in this turn
    fn now_or_never(self) -> several::Now<Self> {
        several::Now(Some(self))
    }
}
