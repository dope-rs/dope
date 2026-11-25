use std::pin::Pin;

use crate::task::storage::fixed::schedule::result::Error;

/// # Safety
/// `held` lends the exact flag that prevents polling while an item is retained.
pub unsafe trait Mode<'d, F> {
    const INITIAL: Self;

    fn held<'a>(&'a mut self, _fiber: Pin<&'a mut F>) -> Result<&'a mut bool, Error> {
        Err(Error::Absent)
    }
}

// SAFETY: fixed slots never lend a held item.
unsafe impl<'d, F> Mode<'d, F> for () {
    const INITIAL: Self = ();
}

pub struct Stream {
    pub(in crate::task::storage::fixed::schedule) held: bool,
}

// SAFETY: the same held flag gates polling and resumes the retained item.
unsafe impl<'d, F> Mode<'d, F> for Stream {
    const INITIAL: Self = Self { held: false };

    fn held<'a>(&'a mut self, _fiber: Pin<&'a mut F>) -> Result<&'a mut bool, Error> {
        Ok(&mut self.held)
    }
}
