use crate::{ask, time};
use std::{convert, pin, task};

pub trait Kind {
    type And<K: Kind>: Kind;
    type Of<Q: Try>;

    fn of<Q: Try>(all: Q) -> Self::Of<Q>;
}

pub enum Whole {}
pub enum Lends {}

impl Kind for Whole {
    type And<K: Kind> = K;
    type Of<Q: Try> = Values<Q>;

    fn of<Q: Try>(all: Q) -> Self::Of<Q> {
        Values(all)
    }
}

impl Kind for Lends {
    type And<K: Kind> = Self;
    type Of<Q: Try> = ask::Asked<Q>;

    fn of<Q: Try>(all: Q) -> Self::Of<Q> {
        all.into()
    }
}

/// an operation that may fail, and whose answer may be lent
pub trait Try: Sized {
    /// false if it cannot fail
    const NAMED: bool = true;
    /// whether `first` is called at the `await`
    const EAGER: bool = false;
    type Kind: Kind;
    type Part;
    type Good<'l>;
    type Owned;
    type Bad;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Self::Part, Self::Bad>>;
    fn lend<'l>(
        part: Self::Part,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<Self::Good<'l>, Self::Bad>;
    fn to_owned(good: Self::Good<'_>) -> Result<Self::Owned, Self::Bad>;

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> task::Poll<Result<Self::Good<'l>, Self::Bad>> {
        look(self, turn, loan)
    }

    fn first<'l>(
        &mut self,
        _: &mut crate::Turn<'_>,
        _: crate::Loan<'l>,
    ) -> Option<task::Poll<Result<Self::Good<'l>, Self::Bad>>> {
        None
    }

    /// the error when its time runs out
    fn late(self: pin::Pin<&mut Self>, _: &mut crate::Turn<'_>) -> time::Late<Self::Bad> {
        time::Late::Unsent
    }

    /// whether it is seen through even if its waiter leaves
    fn is_kept(&self) -> bool {
        false
    }
}

pub(crate) fn look<'l, Q: Try>(
    all: pin::Pin<&mut Q>,
    turn: &mut crate::Turn<'_>,
    loan: crate::Loan<'l>,
) -> task::Poll<Result<Q::Good<'l>, Q::Bad>> {
    match all.step(turn) {
        task::Poll::Ready(Ok(part)) => task::Poll::Ready(Q::lend(part, turn, loan)),
        task::Poll::Ready(Err(error)) => task::Poll::Ready(Err(error)),
        task::Poll::Pending => task::Poll::Pending,
    }
}

impl<T, E, F: crate::Op<Output = Result<T, E>>> Try for F {
    type Kind = Whole;
    type Part = T;
    type Good<'l> = T;
    type Owned = T;
    type Bad = E;

    fn step(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Result<T, E>> {
        self.poll(turn)
    }

    fn lend<'l>(part: T, _: &mut crate::Turn<'_>, _: crate::Loan<'l>) -> Result<T, E> {
        Ok(part)
    }

    fn to_owned(good: T) -> Result<T, E> {
        Ok(good)
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<E> {
        match crate::Op::late(self, turn) {
            time::Late::Unsent => time::Late::Unsent,
            time::Late::Told(Err(error)) => time::Late::Told(error),
            time::Late::Told(Ok(_)) | time::Late::Sent => time::Late::Sent,
        }
    }

    fn is_kept(&self) -> bool {
        crate::Op::is_kept(self)
    }
}

/// an operation without effects, dropped at any time
#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Safe<F>(#[pin] pub F);

impl<F: crate::Op> crate::Op for Safe<F> {
    type Output = F::Output;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<F::Output> {
        self.project().0.poll(turn)
    }
}

/// an operation that cannot fail, as a `Try`
#[pin_project::pin_project]
pub struct Sure<F>(#[pin] pub(crate) F);

impl<F: crate::Op> Try for Sure<F> {
    const NAMED: bool = false;
    type Kind = Whole;
    type Part = F::Output;
    type Good<'l> = F::Output;
    type Owned = F::Output;
    type Bad = convert::Infallible;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<F::Output, Self::Bad>> {
        self.project().0.poll(turn).map(Ok)
    }

    fn lend<'l>(
        part: F::Output,
        _: &mut crate::Turn<'_>,
        _: crate::Loan<'l>,
    ) -> Result<F::Output, Self::Bad> {
        Ok(part)
    }

    fn to_owned(good: F::Output) -> Result<F::Output, Self::Bad> {
        Ok(good)
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<Self::Bad> {
        self.project().0.late(turn).mute()
    }

    fn is_kept(&self) -> bool {
        self.0.is_kept()
    }
}

/// an operation with an owned answer
#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Values<Q>(#[pin] pub(crate) Q);

impl<Q: Try> crate::Op for Values<Q> {
    type Output = Result<Q::Owned, Q::Bad>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        let look = self.project().0.look(turn, crate::Loan::HERE);
        look.map(|good| Q::to_owned(good?))
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<Self::Output> {
        self.project().0.late(turn).failed()
    }

    fn is_kept(&self) -> bool {
        self.0.is_kept()
    }
}

/// joined operations that cannot fail
#[pin_project::pin_project]
#[must_use = "an operation does nothing unless it is awaited"]
pub struct All<Q>(#[pin] pub(crate) Values<Q>);

impl<Q: Try<Bad = convert::Infallible>> crate::Op for All<Q> {
    type Output = Q::Owned;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        self.project().0.poll(turn).map(|Ok(all)| all)
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<Self::Output> {
        crate::Op::late(self.project().0, turn).mute()
    }

    fn is_kept(&self) -> bool {
        crate::Op::is_kept(&self.0)
    }
}
