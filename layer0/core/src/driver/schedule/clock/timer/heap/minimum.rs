use std::mem;

use crate::driver::schedule::clock::timer::heap;

/// Exact capability proving that an armed minimum exists.
pub struct Minimum<'a, P: Ord, R> {
    pub(super) root: heap::raw::Root<'a, P, R>,
}

impl<'a, P: Ord, R> Minimum<'a, P, R> {
    pub fn priority(&self) -> &P {
        self.root.priority()
    }

    /// Removes the minimum, marks its slot fired, and borrows its live resident.
    pub fn fire(self) -> &'a R {
        self.root.fire()
    }
}

const _: () = {
    assert!(mem::size_of::<Minimum<'_, u8, u8>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Minimum<'_, u8, u8>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Option<Minimum<'_, u8, u8>>>() == mem::size_of::<usize>());
};
