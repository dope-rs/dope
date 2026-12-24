use crate::{ask::part, several, time};
use std::{pin, task};

/// two operations at once, done when both are or one fails
#[pin_project::pin_project]
pub struct Two<A: part::Try, B: part::Try> {
    #[pin]
    one: several::Piece<A>,
    #[pin]
    two: several::Piece<B>,
}

impl<A: part::Try, B: part::Try> Two<A, B> {
    pub(super) const fn new(one: A, two: B) -> Self {
        Self {
            one: several::Piece::new(one),
            two: several::Piece::new(two),
        }
    }
}

impl<A: part::Try, B: part::Try<Bad = A::Bad>> part::Try for Two<A, B> {
    type Kind = <A::Kind as part::Kind>::And<B::Kind>;
    type Part = (A::Part, B::Part);
    type Good<'l> = (A::Good<'l>, B::Good<'l>);
    type Owned = (A::Owned, B::Owned);
    type Bad = A::Bad;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Self::Part, A::Bad>> {
        let mut this = self.project();
        let one = this.one.as_mut().step(turn)?;
        match (one, this.two.as_mut().step(turn)?) {
            (Some(one), Some(two)) => task::Poll::Ready(Ok((one, two))),
            (one, two) => {
                this.one.keep(one);
                this.two.keep(two);
                task::Poll::Pending
            }
        }
    }

    fn lend<'l>(
        (one, two): Self::Part,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<Self::Good<'l>, A::Bad> {
        Ok((A::lend(one, turn, loan)?, B::lend(two, turn, loan)?))
    }

    fn to_owned((one, two): Self::Good<'_>) -> Result<Self::Owned, A::Bad> {
        Ok((A::to_owned(one)?, B::to_owned(two)?))
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<A::Bad> {
        let this = self.project();
        let one = this.one.late(turn);
        if let time::Late::Told(_) = one {
            return one;
        }
        match (one, this.two.late(turn)) {
            (_, time::Late::Told(why)) => time::Late::Told(why),
            (time::Late::Unsent, time::Late::Unsent) => time::Late::Unsent,
            _ => time::Late::Sent,
        }
    }

    fn is_kept(&self) -> bool {
        self.one.is_kept() || self.two.is_kept()
    }
}
