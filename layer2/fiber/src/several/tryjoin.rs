use crate::{
    ask::part::{self, Kind as _},
    several,
};

/// all answers, or the first error
pub trait TryJoin {
    type All;

    fn try_join(self) -> Self::All;
}

type Of<Q> = <<Q as part::Try>::Kind as part::Kind>::Of<Q>;

fn all<Q: part::Try>(all: Q) -> Of<Q> {
    Q::Kind::of(all)
}

pub(super) type Three<A, B, C> = several::Two<A, several::Two<B, C>>;
pub(super) type Four<A, B, C, D> = several::Two<A, Three<B, C, D>>;
pub(super) type Five<A, B, C, D, E> = several::Two<A, Four<B, C, D, E>>;

impl<A: part::Try, B: part::Try<Bad = A::Bad>> TryJoin for (A, B) {
    type All = Of<several::Two<A, B>>;

    fn try_join(self) -> Self::All {
        let (a, b) = self;
        all(several::Two::new(a, b))
    }
}

impl<A, B, C> TryJoin for (A, B, C)
where
    A: part::Try,
    B: part::Try<Bad = A::Bad>,
    C: part::Try<Bad = A::Bad>,
{
    type All = Of<several::Flat<Three<A, B, C>, 3>>;

    fn try_join(self) -> Self::All {
        let (a, b, c) = self;
        let rest = several::Two::new(b, c);
        all(several::Flat(several::Two::new(a, rest)))
    }
}

impl<A, B, C, D> TryJoin for (A, B, C, D)
where
    A: part::Try,
    B: part::Try<Bad = A::Bad>,
    C: part::Try<Bad = A::Bad>,
    D: part::Try<Bad = A::Bad>,
{
    type All = Of<several::Flat<Four<A, B, C, D>, 4>>;

    fn try_join(self) -> Self::All {
        let (a, b, c, d) = self;
        let rest = several::Two::new(b, several::Two::new(c, d));
        all(several::Flat(several::Two::new(a, rest)))
    }
}

impl<A, B, C, D, E> TryJoin for (A, B, C, D, E)
where
    A: part::Try,
    B: part::Try<Bad = A::Bad>,
    C: part::Try<Bad = A::Bad>,
    D: part::Try<Bad = A::Bad>,
    E: part::Try<Bad = A::Bad>,
{
    type All = Of<several::Flat<Five<A, B, C, D, E>, 5>>;

    fn try_join(self) -> Self::All {
        let (a, b, c, d, e) = self;
        let rest = several::Two::new(c, several::Two::new(d, e));
        let rest = several::Two::new(b, rest);
        all(several::Flat(several::Two::new(a, rest)))
    }
}

impl<F: part::Try, const N: usize> TryJoin for [F; N] {
    type All = Of<several::Row<F, N>>;

    fn try_join(self) -> Self::All {
        all(several::Row::new(self))
    }
}
