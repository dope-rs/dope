mod sealed;

pub use sealed::cell::Cell;

/// a fiber that lies in a `Cell`
pub trait Make {
    /// the size of the fiber, for its `Cell`
    const SIZE: usize = {
        const fn of<'l, I, F>(_: &impl Fn(I, &'l mut crate::Frame) -> F) -> usize {
            size_of::<F>()
        }
        of(&Self::make)
    };
    type Input;
    type Output<'l>
    where
        Self: 'l;

    fn make<'l>(
        input: Self::Input,
        fiber: &'l mut crate::Frame,
    ) -> impl Future<Output = Self::Output<'l>>
    where
        Self: 'l;
}

/// what to do with the answer, in the turn it comes
pub trait Show<M: Make> {
    type Out;

    fn show<'l>(self, reply: M::Output<'l>, turn: &mut crate::Turn<'_>) -> Self::Out
    where
        M: 'l;
}

impl<M: Make> Show<M> for () {
    type Out = ();

    fn show<'l>(self, _: M::Output<'l>, _: &mut crate::Turn<'_>)
    where
        M: 'l,
    {
    }
}
