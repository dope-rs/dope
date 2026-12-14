use o3::depot::queue::ring;

use crate::store::done::Entry;

/// Exclusive reservation of one already allocated completion slot.
pub struct Vacancy<'a, E>(pub(in crate::store::done) ring::raw::Vacant<'a, Entry<E>>);

impl<E> Vacancy<'_, E> {
    pub fn push(self, value: E) {
        self.0.push_back(Entry {
            suppressed: false,
            event: value,
        });
    }
}
