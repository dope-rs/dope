//! Clone-aware retained reply values.

use crate::reply::retain;

/// A value detached from its reply slot without releasing its resources.
pub struct Retained<'arena, 'region, T> {
    pub(super) value: T,
    pub(super) held: retain::Held<'arena, 'region>,
}

impl<'arena, 'region, T> Retained<'arena, 'region, T> {
    pub(crate) const fn new(value: T, held: retain::Held<'arena, 'region>) -> Self {
        Self { value, held }
    }

    pub fn into_parts(self) -> (T, retain::Held<'arena, 'region>) {
        (self.value, self.held)
    }
}
