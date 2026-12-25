use crate::{ask::part, several, time};
use dope::timer;
use std::{pin, task};

#[pin_project::pin_project]
#[must_use = "a question does nothing unless it is awaited"]
pub struct Asked<Q> {
    #[pin]
    all: Q,
    limit: Option<time::Limit>,
}

impl<Q> Asked<Q> {
    pub(crate) const fn new(all: Q) -> Self {
        Self { all, limit: None }
    }
}

impl<Q: part::Try> Asked<Q> {
    pub fn timeout(self, limit: impl Into<timer::Span>) -> Self {
        Self {
            limit: time::Limit::span(limit.into()),
            ..self
        }
    }

    pub fn timeout_at(self, deadline: timer::Due) -> Self {
        Self {
            limit: time::Limit::end(deadline),
            ..self
        }
    }

    pub fn select<F: crate::Await>(self, other: F) -> several::Select<Self, F> {
        several::Select(Some(self), Some(other))
    }

    pub fn into_owned(self) -> part::Values<Self> {
        part::Values(self)
    }
}

impl<Q: part::Try> From<Q> for Asked<Q> {
    fn from(all: Q) -> Self {
        Self::new(all)
    }
}

fn over<Q: part::Try<Bad: From<time::Elapsed>>>(
    all: pin::Pin<&mut Q>,
    turn: &mut crate::Turn<'_>,
) -> Q::Bad {
    match all.late(turn).told() {
        Ok(error) => error,
        Err(late) => late.into(),
    }
}

impl<Q: part::Try<Bad: From<time::Elapsed>>> part::Try for Asked<Q> {
    type Kind = part::Lends;
    type Part = Q::Part;
    type Good<'l> = Q::Good<'l>;
    type Owned = Q::Owned;
    type Bad = Q::Bad;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Q::Part, Q::Bad>> {
        let mut this = self.project();
        let result = this.all.as_mut().step(turn);
        if let Some(limit) = this.limit
            && result.is_pending()
            && limit.is_over(turn)
        {
            return task::Poll::Ready(Err(over(this.all, turn)));
        }
        result
    }

    fn lend<'l>(
        part: Q::Part,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<Q::Good<'l>, Q::Bad> {
        Q::lend(part, turn, loan)
    }

    fn to_owned(good: Q::Good<'_>) -> Result<Q::Owned, Q::Bad> {
        Q::to_owned(good)
    }

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> task::Poll<Result<Q::Good<'l>, Q::Bad>> {
        let mut this = self.project();
        let result = this.all.as_mut().look(turn, loan);
        if let Some(limit) = this.limit
            && result.is_pending()
            && limit.is_over(turn)
        {
            return task::Poll::Ready(Err(over(this.all, turn)));
        }
        result
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<Q::Bad> {
        self.project().all.late(turn)
    }

    fn is_kept(&self) -> bool {
        self.all.is_kept()
    }
}

impl<Q: part::Try<Bad: From<time::Elapsed>>> crate::Await for Asked<Q> {
    const EAGER: bool = Q::EAGER;

    type Output<'l> = Result<Q::Good<'l>, Q::Bad>;

    fn first<'l>(
        &mut self,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Option<task::Poll<Self::Output<'l>>> {
        let first = self.all.first(turn, loan)?;
        if let Some(limit) = &mut self.limit
            && first.is_pending()
            && limit.is_over(turn)
        {
            return None;
        }
        Some(first)
    }

    fn look<'l>(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> task::Poll<Self::Output<'l>> {
        <Self as part::Try>::look(self, turn, loan)
    }
}
