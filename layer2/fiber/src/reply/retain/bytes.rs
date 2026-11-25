use std::mem;

use o3::mem::rc;

use crate::reply::retain::pool;

/// Owns retained bytes for one exact reply entry.
#[repr(transparent)]
pub struct Bytes<'arena, 'region> {
    active: pool::Active<'arena, 'region>,
}

impl<'arena, 'region> Bytes<'arena, 'region> {
    pub(in crate::reply::retain) const fn new(
        active: pool::Active<'arena, 'region>,
    ) -> Self {
        Self { active }
    }

    pub fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            active: self.active.try_share()?,
        })
    }
}

impl Drop for Bytes<'_, '_> {
    fn drop(&mut self) {
        self.active.drop_bytes();
    }
}

const _: [(); mem::size_of::<Bytes<'static, 'static>>()] = [(); mem::size_of::<usize>()];
const _: [(); mem::size_of::<Option<Bytes<'static, 'static>>>()] = [(); mem::size_of::<usize>()];
