use crate::{
    client::deadline::{self, book},
    network::conn::pool,
};
use dope_core::driver::{route::Identity, schedule::clock};
use o3::depot::heap;

pub(super) enum Entry<'a, 'd, ID: Identity> {
    Vacant(Slot<'a, 'd, ID, false>),
    Occupied(Slot<'a, 'd, ID, true>, book::Priority<'d>),
}

pub(super) struct Slot<'a, 'd, ID: Identity, const LIVE: bool> {
    book: &'a mut book::Book<'d, ID>,
    key: pool::Key<'d, ID>,
    position: u32,
}

impl<'a, 'd, ID: Identity> Entry<'a, 'd, ID> {
    /// # Safety
    /// The key's physical index must belong to this book's companion connection pool.
    pub(super) unsafe fn lookup(book: &'a mut book::Book<'d, ID>, key: pool::Key<'d, ID>) -> Self {
        let position = unsafe { book.entries.position(key) };
        if position != u32::MAX {
            // SAFETY: every non-vacant reverse position names an initialized heap member.
            let &(member, first) = unsafe { book.entries.heap_value(position as usize) };
            if member == key {
                return Self::Occupied(
                    Slot {
                        book,
                        key,
                        position,
                    },
                    first,
                );
            }
        }
        Self::Vacant(Slot {
            book,
            key,
            position,
        })
    }
}

impl<'a, 'd, ID: Identity> Slot<'a, 'd, ID, false> {
    pub(super) fn insert(self, first: book::Priority<'d>) -> &'a mut book::Lane<'d> {
        let heap = &mut self.book.entries;
        // SAFETY: this index is either absent with one spare position, or replaces
        // its own former generation. No other book operation can observe the loan.
        unsafe {
            if self.position == u32::MAX {
                heap::raw::Source::append(heap, (self.key, first));
            } else {
                heap::raw::Source::replace::<false>(
                    heap,
                    self.position as usize,
                    (self.key, first),
                );
            }
            heap.resident_mut(self.key).write(book::Lane::EMPTY)
        }
    }
}

impl<'a, 'd, ID: Identity> Slot<'a, 'd, ID, true> {
    pub(super) fn first<'b>(
        book: &'b book::Book<'d, ID>,
    ) -> Option<&'b (pool::Key<'d, ID>, book::Priority<'d>)> {
        // SAFETY: the book preserves the initialized dense prefix and its reverse index.
        unsafe { book.entries.heap_first() }
    }

    pub(super) fn due(
        book: &'a mut book::Book<'d, ID>,
        now: clock::Moment<'d>,
    ) -> Option<(Self, deadline::Kind)> {
        let &(key, (at, kind)) = Self::first(book)?;
        if at > now {
            return None;
        }
        Some((
            Self {
                book,
                key,
                position: 0,
            },
            kind,
        ))
    }

    pub(super) fn key(&self) -> pool::Key<'d, ID> {
        self.key
    }

    pub(super) fn lane(&mut self) -> &mut book::Lane<'d> {
        // SAFETY: insertion initialized this exact member's lane before lending the book again.
        unsafe { self.book.entries.resident_mut(self.key).assume_init_mut() }
    }

    pub(super) fn replace(self, next: book::Priority<'d>) {
        // SAFETY: this exclusive loan retains the same member and position.
        unsafe {
            heap::raw::Source::replace::<true>(
                &mut self.book.entries,
                self.position as usize,
                (self.key, next),
            )
        };
    }

    pub(super) fn remove(self) {
        // SAFETY: removal consumes the initialized member. Its Copy lane has no destruction.
        unsafe { heap::raw::Source::remove(&mut self.book.entries, self.position as usize) };
    }
}
