use crate::resource;

/// one resource out of the tuple of all
pub trait Part<I> {
    type Out;

    fn part(&self) -> Self::Out;
}

impl<P> Part<()> for &P {
    type Out = Self;

    fn part(&self) -> Self {
        self
    }
}

impl<A: Copy, B> Part<()> for (A, B) {
    type Out = A;

    fn part(&self) -> A {
        self.0
    }
}

impl<A, B: Part<I>, I> Part<resource::Next<I>> for (A, B) {
    type Out = B::Out;

    fn part(&self) -> B::Out {
        self.1.part()
    }
}
