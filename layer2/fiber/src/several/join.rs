use crate::{
    ask::part,
    several::{self, TryJoin as _, tryjoin},
};

/// all answers, errors included
pub trait Join {
    type All: crate::Op;

    fn join(self) -> Self::All;
}

impl<A: crate::Op, B: crate::Op> Join for (A, B) {
    type All = part::All<several::Two<part::Sure<A>, part::Sure<B>>>;

    fn join(self) -> Self::All {
        let (a, b) = self;
        part::All((part::Sure(a), part::Sure(b)).try_join())
    }
}

impl<A: crate::Op, B: crate::Op, C: crate::Op> Join for (A, B, C) {
    type All =
        part::All<several::Flat<tryjoin::Three<part::Sure<A>, part::Sure<B>, part::Sure<C>>, 3>>;

    fn join(self) -> Self::All {
        let (a, b, c) = self;
        part::All((part::Sure(a), part::Sure(b), part::Sure(c)).try_join())
    }
}

impl<A: crate::Op, B: crate::Op, C: crate::Op, D: crate::Op> Join for (A, B, C, D) {
    type All = part::All<
        several::Flat<tryjoin::Four<part::Sure<A>, part::Sure<B>, part::Sure<C>, part::Sure<D>>, 4>,
    >;

    fn join(self) -> Self::All {
        let (a, b, c, d) = self;
        let all = (part::Sure(a), part::Sure(b), part::Sure(c), part::Sure(d));
        part::All(all.try_join())
    }
}

impl<A, B, C, D, E> Join for (A, B, C, D, E)
where
    A: crate::Op,
    B: crate::Op,
    C: crate::Op,
    D: crate::Op,
    E: crate::Op,
{
    type All = part::All<
        several::Flat<
            tryjoin::Five<
                part::Sure<A>,
                part::Sure<B>,
                part::Sure<C>,
                part::Sure<D>,
                part::Sure<E>,
            >,
            5,
        >,
    >;

    fn join(self) -> Self::All {
        let (a, b, c, d, e) = self;
        let (a, b, c) = (part::Sure(a), part::Sure(b), part::Sure(c));
        part::All((a, b, c, part::Sure(d), part::Sure(e)).try_join())
    }
}

impl<F: crate::Op, const N: usize> Join for [F; N] {
    type All = part::All<several::Row<part::Sure<F>, N>>;

    fn join(self) -> Self::All {
        part::All(self.map(part::Sure).try_join())
    }
}
