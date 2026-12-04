use {
    dope_manifold::network::wire::receive,
    std::{array, num},
};

/// Exact two-item receive batch used by multi-output test policies.
pub struct Pair<T> {
    items: array::IntoIter<T, 2>,
}

impl<T> Pair<T> {
    pub(crate) fn new(items: [T; 2]) -> Self {
        Self {
            items: items.into_iter(),
        }
    }
}

impl<T> Iterator for Pair<T> {
    type Item = T;

    fn next(&mut self) -> Option<Self::Item> {
        self.items.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.items.size_hint()
    }
}

impl<T> ExactSizeIterator for Pair<T> {
    fn len(&self) -> usize {
        self.items.len()
    }
}

// SAFETY: the array iterator reports exactly its remaining items, at most two.
unsafe impl<T> receive::raw::Batch for Pair<T> {
    const MAX_ITEMS: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(1);
}
