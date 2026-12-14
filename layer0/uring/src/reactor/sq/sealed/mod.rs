mod retain;
mod service;

use std::{marker, num::NonZero, sync::atomic};

use o3::depot::{capacity, queue::ring};

use crate::reactor::sq;

#[derive(Debug)]
pub(super) struct Cursor {
    head: u32,
    published_tail: u32,
    entries: NonZero<u32>,
}

pub(super) struct Permit<Op>(marker::PhantomData<fn(Op) -> Op>);

impl ring::raw::Access for Cursor {
    type Entry = sq::Entry;
    type Permit<Op> = Permit<Op>;
}

#[derive(Debug)]
pub(crate) struct State {
    head: *const atomic::AtomicU32,
    tail: *const atomic::AtomicU32,
    flags: *const atomic::AtomicU32,
    cursor: ring::raw::Plane<Cursor>,
}

impl State {
    pub(crate) fn new(mapped: sq::Setup) -> Self {
        let (axis, [head, tail], (flags, entries)) = mapped.into_inner();
        let cursor = unsafe {
            let start = (*head).load(atomic::Ordering::Acquire);
            let end = (*tail).load(atomic::Ordering::Relaxed);
            let state = Cursor {
                head: start,
                published_tail: end,
                entries: axis.entries(),
            };
            ring::raw::Plane::new(entries, axis.mask(), end, state)
        };
        Self {
            head,
            tail,
            flags,
            cursor,
        }
    }

    /// The kernel cannot advance past the last published tail.
    pub(in crate::reactor) fn refresh_head(&mut self) {
        if self.cursor.state.head != self.cursor.state.published_tail {
            // SAFETY: construction binds this atomic to the live ring mapping.
            self.cursor.state.head = unsafe { &*self.head }.load(atomic::Ordering::Acquire);
        }
    }

    pub(crate) fn publish(&mut self) {
        self.refresh_head();
        if self.cursor.position != self.cursor.state.published_tail {
            // SAFETY: construction binds this atomic to the live ring mapping.
            unsafe { &*self.tail }.store(self.cursor.position, atomic::Ordering::Release);
            self.cursor.state.published_tail = self.cursor.position;
        }
    }

    pub(crate) fn pending(&self) -> sq::Pending {
        sq::Pending::from_raw(self.cursor.position.wrapping_sub(self.cursor.state.head))
    }

    pub(crate) fn retire(&mut self) {
        self.refresh_head();
        let state = &mut self.cursor.state;
        state.published_tail = state.head;
        self.cursor.position = state.head.wrapping_add(state.entries.get());
    }

    pub(super) fn try_refresh(&mut self) -> Result<(), sq::Pending> {
        self.refresh_head();
        let pending = self.pending();
        if pending.0.get() == self.cursor.state.entries.get() {
            return Err(pending);
        }
        Ok(())
    }

    pub(in crate::reactor) fn is_empty(&self) -> bool {
        self.cursor.position == self.cursor.state.head
    }

    pub(super) fn has_capacity<const N: usize>(&self, required: capacity::Limit<N>) -> bool {
        self.cursor.state.entries.get() - self.pending().0.get() >= required.count().get()
    }

    /// Samples kernel-owned flags for this single-issuer ring.
    pub(crate) fn flags(&self) -> u32 {
        // SAFETY: construction binds this atomic to the live SQ ring mapping.
        unsafe { &*self.flags }.load(atomic::Ordering::Acquire)
    }

    pub(super) fn edit<T>(
        vacancy: sq::Vacancy<'_, T>,
    ) -> ring::raw::Reservation<'_, Cursor, sq::Entry, 1> {
        vacancy.0.cursor.reserve(Permit(marker::PhantomData))
    }

    pub(super) fn prepare<'q, 'e, T, const N: usize>(
        &'q mut self,
        entries: &'e [sq::Owned<T>; N],
    ) -> sq::Prepared<'q, 'e, T, N> {
        sq::Prepared {
            slot: self.cursor.reserve(Permit(marker::PhantomData)),
            entries,
        }
    }
}
