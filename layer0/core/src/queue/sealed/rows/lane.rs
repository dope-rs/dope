use crate::queue::{self, sealed::rows};
use dope_sys::kernel;
use o3::proof::region;
use std::{marker, ptr};

/// where the rows of a field lie, and where they come back to
pub struct Lane<'d, F, T> {
    pub(super) base: ptr::NonNull<T>,
    pub(in crate::queue) count: usize,
    pub(super) field: marker::PhantomData<(region::Sprout<'d, F>, *mut T)>,
}

#[cold]
fn wild(index: usize, count: usize) -> ! {
    kernel::raw::Native::invalid(format_args!("row {index} of {count}"))
}

impl<'d, F: queue::Field, T> Lane<'d, F, T> {
    pub(in crate::queue::sealed) fn check<const HIDDEN: bool>(
        &self,
        row: &impl rows::Place<T>,
    ) -> usize {
        let offset = row.addr().wrapping_sub(self.base.as_ptr().addr());
        if HIDDEN && offset >= self.count * size_of::<T>() {
            kernel::raw::Native::invalid(format_args!("row of another lane"));
        }
        offset / size_of::<T>()
    }

    pub fn show(&self, loan: queue::Loan<'d, (), T>) -> (queue::Loan<'d, F, T>, usize) {
        let index = self.check::<true>(&loan);
        let row = loan.row;
        let field = marker::PhantomData;
        (queue::Loan { row, field }, index)
    }

    pub(in crate::queue) fn at(&self, index: usize) -> ptr::NonNull<T> {
        if index >= self.count {
            wild(index, self.count);
        }
        // SAFETY: the lease keeps the original slice live and the checked index is below its fixed row count
        unsafe { self.base.add(index) }
    }

    pub(in crate::queue) const fn base(&self) -> ptr::NonNull<T> {
        self.base
    }

    pub fn settle<'q, K: rows::Kind>(
        &self,
        receipt: queue::Receipt<'q, 'd, F, K>,
    ) -> (queue::Loan<'d, F, T>, K::Reply, queue::Opened<'q>)
    where
        T: rows::Lend<K>,
    {
        let mut place = self.place(&receipt.row);
        let reply = K::reply(receipt.row);
        // SAFETY: the branded receipt ends the one flight of this row, so its lane may lend it again
        let row = unsafe { place.as_mut() };
        let field = marker::PhantomData;
        (queue::Loan { row, field }, reply, receipt.opened)
    }

    /// ends the `K` that holds this row, if it still waits: it comes back with that for a reason
    pub fn cancel<'q, K: rows::Kind, C: queue::More>(
        &self,
        index: u32,
        slots: queue::Slots<'q, 'd, C>,
    ) -> queue::Slots<'q, 'd, C::Less> {
        use crate::queue::sealed::rows::word;
        let row = self.at(index as usize);
        slots.cancel(word::<F>(K::OP, row.addr().get() as u64))
    }

    pub fn index(&self, loan: &queue::Loan<'d, F, T>) -> u32 {
        self.check::<false>(loan) as u32
    }

    pub(in crate::queue) fn place(&self, row: &rows::Row) -> ptr::NonNull<T> {
        use crate::queue::sealed::rows::{MASK, stray};
        use std::num::NonZeroUsize;
        match NonZeroUsize::new((row.0.word & MASK) as usize) {
            Some(at) => self.base.with_addr(at),
            None => stray(&row.0),
        }
    }
}

const _: () = {
    use crate::queue::Tag;
    assert!(size_of::<Lane<'_, Tag<0>, u64>>() == 16);
};
