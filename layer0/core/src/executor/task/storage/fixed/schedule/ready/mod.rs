use std::num::NonZero;

use o3::depot::queue::links;

pub mod owned;
pub(super) mod raw;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Global(pub(super) links::Index);

impl Global {
    pub(in crate::executor::task::storage) fn new(position: NonZero<u32>) -> Self {
        Self(position.into())
    }

    pub(in crate::executor::task::storage) fn from_slot(index: u32) -> Self {
        // SAFETY: an admitted native slot is below its u32 capacity.
        Self::new(unsafe { NonZero::new_unchecked(index + 1) })
    }

    pub(in crate::executor::task::storage) const fn get(self) -> usize {
        self.0.get()
    }
}

const _: () = {
    assert!(std::mem::size_of::<Global>() == std::mem::size_of::<u32>());
    assert!(std::mem::size_of::<Option<Global>>() == std::mem::size_of::<Global>());
};
