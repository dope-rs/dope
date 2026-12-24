use crate::ring;

/// free places for submission entries
pub struct Entries<'q>(pub(super) &'q mut ring::raw::Queues);

impl Entries<'_> {
    /// # Safety
    ///
    /// a place is free, and the entry's memory is lent until it completes
    pub unsafe fn push(&mut self, entry: ring::raw::Entry) {
        self.0.entries.push(entry);
    }

    /// # Safety
    ///
    /// a place is free, and the entry's memory is lent until it completes
    pub unsafe fn lend(&mut self, mut entry: ring::raw::Entry) {
        use crate::ring::raw::LENT;
        entry.word |= LENT;
        self.0.lent += 1;
        // SAFETY: the caller vouches for the place and lends the memory until the return
        unsafe { self.push(entry) };
    }
}

const _: () = assert!(size_of::<Entries<'_>>() == size_of::<usize>());
