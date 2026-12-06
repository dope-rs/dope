use std::array;

pub mod raw;

pub struct Members<I, const N: usize>(pub(in crate::reply) I);

impl<I: Iterator, const N: usize> IntoIterator for Members<I, N> {
    type Item = I::Item;
    type IntoIter = I;

    fn into_iter(self) -> I {
        self.0
    }
}

impl<T, const N: usize> From<[T; N]> for Members<array::IntoIter<T, N>, N> {
    fn from(values: [T; N]) -> Self {
        Self(values.into_iter())
    }
}

impl<const N: usize> Members<(), N> {
    /// Builds each command tag by position, from last to first.
    pub fn indexed<S: Copy, K: From<(S, usize)>>(
        source: S,
    ) -> Members<impl DoubleEndedIterator<Item = K>, N> {
        Members((0..N).map(move |position| K::from((source, position))))
    }
}
