use crate::reply::retain::pool;
use std::mem;
/// Owns retained values for one exact reply entry.
#[repr(transparent)]
pub struct Values<'arena, 'region> {
    active: pool::Active<'arena, 'region>,
}

impl<'arena, 'region> Values<'arena, 'region> {
    pub(in crate::reply::retain) const fn new(active: pool::Active<'arena, 'region>) -> Self {
        Self { active }
    }
}

impl Drop for Values<'_, '_> {
    fn drop(&mut self) {
        self.active.drop_values();
    }
}

const _: [(); mem::size_of::<Values<'_, '_>>()] = [(); mem::size_of::<usize>()];
const _: [(); mem::size_of::<Option<Values<'_, '_>>>()] = [(); mem::size_of::<usize>()];
