use crate::{
    ask::part,
    several::{self, Nest as _},
    time,
};
use std::{pin, task};

/// nested pairs of operations, answered as one tuple of `N`
#[pin_project::pin_project]
pub struct Flat<Q, const N: usize>(#[pin] pub(super) Q);

impl<Q, const N: usize> part::Try for Flat<Q, N>
where
    Q: part::Try<Owned: several::Nest<N>>,
    for<'l> Q::Good<'l>: several::Nest<N>,
{
    type Kind = Q::Kind;
    type Part = Q::Part;
    type Good<'l> = <Q::Good<'l> as several::Nest<N>>::Flat;
    type Owned = <Q::Owned as several::Nest<N>>::Flat;
    type Bad = Q::Bad;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Q::Part, Q::Bad>> {
        self.project().0.step(turn)
    }

    fn lend<'l>(
        part: Q::Part,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<Self::Good<'l>, Q::Bad> {
        Ok(Q::lend(part, turn, loan)?.flat())
    }

    fn to_owned(good: Self::Good<'_>) -> Result<Self::Owned, Q::Bad> {
        Ok(Q::to_owned(several::Nest::nest(good))?.flat())
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<Q::Bad> {
        self.project().0.late(turn)
    }

    fn is_kept(&self) -> bool {
        self.0.is_kept()
    }
}
