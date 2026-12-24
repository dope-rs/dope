use crate::sealed::{held, number};
use std::{ops, pin, task};

/// an answer is lent until the next `await`
///
/// ```compile_fail,E0499
/// use dope_fiber::Await;
///
/// #[dope_fiber::fiber]
/// async fn both<Q: for<'l> Await<Output<'l> = &'l str>>(one: Q, two: Q) -> usize {
///     let first = one.await;
///     let second = two.await;
///     first.len() + second.len()
/// }
/// ```
///
/// a plain future is not an operation
///
/// ```compile_fail,E0277
/// #[dope_fiber::fiber]
/// async fn plain() -> u32 {
///     std::future::ready(1).await
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an operation of a fiber",
    note = "mark an async function with #[fiber]; take the answer of a question as values with `.into_owned()`"
)]
pub trait Await: Sized {
    /// whether `first` is called at the `await`
    const EAGER: bool = false;

    type Output<'l>;

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>>;

    /// an answer that needs no turn
    fn here<'l>(&mut self, _: crate::Loan<'l>) -> Option<Self::Output<'l>> {
        None
    }

    /// a first poll at the `await`, `None` leaves it to `look`
    fn first<'l>(
        &mut self,
        _: &mut crate::Turn<'_>,
        _: crate::Loan<'l>,
    ) -> Option<task::Poll<Self::Output<'l>>> {
        None
    }

    fn wait(self, fiber: &mut crate::Frame) -> Look<'_, Self> {
        Look {
            op: self,
            fiber: number::Number::of(fiber),
            loan: crate::Loan::HERE,
        }
    }
}

impl<F: crate::Op> Await for F {
    const EAGER: bool = <F as crate::Op>::EAGER;

    type Output<'l> = F::Output;

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
        _: crate::Loan<'l>,
    ) -> task::Poll<F::Output> {
        self.poll(turn)
    }

    fn here<'l>(&mut self, _: crate::Loan<'l>) -> Option<F::Output> {
        <F as crate::Op>::here(self)
    }

    fn first<'l>(
        &mut self,
        turn: &mut crate::Turn<'_>,
        _: crate::Loan<'l>,
    ) -> Option<task::Poll<F::Output>> {
        <F as crate::Op>::first(self, turn)
    }
}

#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Look<'l, F> {
    #[pin]
    op: F,
    fiber: number::Number,
    loan: crate::Loan<'l>,
}

impl<'l, F: Await> Look<'l, F> {
    #[inline(always)]
    pub fn now(mut self) -> ops::ControlFlow<F::Output<'l>, Self> {
        if let Some(out) = self.op.here(self.loan) {
            return ops::ControlFlow::Break(out);
        }
        if const { F::EAGER }
            && let Some(out) = held::Held::first(&mut self.op, self.fiber, self.loan)
        {
            return ops::ControlFlow::Break(out);
        }
        ops::ControlFlow::Continue(self)
    }
}

impl<'l, F: Await> Future for Look<'l, F> {
    type Output = F::Output<'l>;

    fn poll(self: pin::Pin<&mut Self>, _: &mut task::Context<'_>) -> task::Poll<Self::Output> {
        let this = self.project();
        held::Held::look(this.op, *this.fiber, *this.loan)
    }
}
