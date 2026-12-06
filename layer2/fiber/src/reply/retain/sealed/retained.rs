use crate::reply::retain::Held;

/// A value detached from its reply slot without releasing its resources.
pub struct Retained<'arena, 'region, T> {
    pub(super) value: T,
    pub(super) held: Held<'arena, 'region>,
}

impl<'arena, 'region, T> Retained<'arena, 'region, T> {
    pub const fn new(value: T, held: Held<'arena, 'region>) -> Self {
        Self { value, held }
    }

    pub fn value(&self) -> &T {
        &self.value
    }

    pub fn into_parts(self) -> (T, Held<'arena, 'region>) {
        (self.value, self.held)
    }
}
