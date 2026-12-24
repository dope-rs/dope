use crate::queue;
use o3::proof::region;
use std::{marker, mem, ops, ptr};

/// hands out each row of a lane once
pub struct Loans<'d, F, T, S> {
    pub(super) base: ptr::NonNull<mem::MaybeUninit<T>>,
    pub(super) rest: ops::Range<usize>,
    pub(super) source: S,
    pub(super) field: marker::PhantomData<(region::Sprout<'d, F>, *mut T)>,
}

impl<'d, F, T: 'd, S: Iterator<Item = T>> Iterator for Loans<'d, F, T, S> {
    type Item = queue::Loan<'d, F, T>;

    fn next(&mut self) -> Option<Self::Item> {
        let at = self.rest.next()?;
        let value = self.source.next()?;
        // SAFETY: the sole lease yields each row of its slice once
        let row = unsafe { self.base.add(at).as_mut() }.write(value);
        let field = marker::PhantomData;
        Some(queue::Loan { row, field })
    }
}
