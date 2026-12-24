/// nested pairs as one tuple of `N`
pub trait Nest<const N: usize> {
    type Flat;

    fn flat(self) -> Self::Flat;

    fn nest(flat: Self::Flat) -> Self;
}

impl<A, B, C> Nest<3> for (A, (B, C)) {
    type Flat = (A, B, C);

    fn flat(self) -> Self::Flat {
        let (a, (b, c)) = self;
        (a, b, c)
    }

    fn nest((a, b, c): Self::Flat) -> Self {
        (a, (b, c))
    }
}

impl<A, B, C, D> Nest<4> for (A, (B, (C, D))) {
    type Flat = (A, B, C, D);

    fn flat(self) -> Self::Flat {
        let (a, (b, (c, d))) = self;
        (a, b, c, d)
    }

    fn nest((a, b, c, d): Self::Flat) -> Self {
        (a, (b, (c, d)))
    }
}

impl<A, B, C, D, E> Nest<5> for (A, (B, (C, (D, E)))) {
    type Flat = (A, B, C, D, E);

    fn flat(self) -> Self::Flat {
        let (a, (b, (c, (d, e)))) = self;
        (a, b, c, d, e)
    }

    fn nest((a, b, c, d, e): Self::Flat) -> Self {
        (a, (b, (c, (d, e))))
    }
}
