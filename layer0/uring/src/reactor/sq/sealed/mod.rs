mod retain;
mod service;

use std::{mem, ptr, sync::atomic};

use o3::{base::num::bounded, depot::capacity};

use crate::reactor::{ring, sq};

#[derive(Debug)]
struct Cursor {
    head: u32,
    tail: u32,
    published_tail: u32,
}

#[derive(Debug)]
pub(crate) struct State {
    head: *const atomic::AtomicU32,
    tail: *const atomic::AtomicU32,
    flags: *const atomic::AtomicU32,
    entries: ptr::NonNull<sq::Entry>,
    axis: ring::Axis,
    cursor: Cursor,
}

impl State {
    pub(crate) fn new(
        mapped: ring::ffi::Mapped<(*const atomic::AtomicU32, ptr::NonNull<sq::Entry>)>,
    ) -> Self {
        let (axis, [head, tail], (flags, entries)) = mapped.into_inner();
        let head_at = unsafe { (*head).load(atomic::Ordering::Acquire) };
        let tail_at = unsafe { (*tail).load(atomic::Ordering::Relaxed) };
        Self {
            head,
            tail,
            flags,
            entries,
            axis,
            cursor: Cursor {
                head: head_at,
                tail: tail_at,
                published_tail: tail_at,
            },
        }
    }

    /// The kernel cannot advance past the last published tail.
    fn refresh_head(&mut self) {
        if self.cursor.head != self.cursor.published_tail {
            // SAFETY: construction binds this atomic to the live ring mapping.
            self.cursor.head = unsafe { &*self.head }.load(atomic::Ordering::Acquire);
        }
    }

    pub(crate) fn publish(&mut self) {
        self.refresh_head();
        if self.cursor.tail != self.cursor.published_tail {
            // SAFETY: construction binds this atomic to the live ring mapping.
            unsafe { &*self.tail }.store(self.cursor.tail, atomic::Ordering::Release);
            self.cursor.published_tail = self.cursor.tail;
        }
    }

    pub(crate) fn pending(&self) -> sq::Pending {
        sq::Pending::from_raw(self.cursor.tail.wrapping_sub(self.cursor.head))
    }

    pub(crate) fn retire(&mut self) {
        self.refresh_head();
        self.cursor.published_tail = self.cursor.head;
        self.cursor.tail = self.cursor.head.wrapping_add(self.axis.entries().get());
    }

    pub(super) fn try_refresh(&mut self) -> Result<(), sq::Pending> {
        self.refresh_head();
        let pending = self.pending();
        if pending.0.get() == self.axis.entries().get() {
            return Err(pending);
        }
        Ok(())
    }

    pub(super) fn is_empty(&self) -> bool {
        self.cursor.tail == self.cursor.head
    }

    pub(super) fn has_capacity<const N: usize>(&self, required: capacity::Limit<N>) -> bool {
        let pending: bounded::raw::U32<0, { u32::MAX }> = self.pending().into();
        self.axis.entries().get() - pending.get() >= required.count().get()
    }

    /// Samples kernel-owned flags for this single-issuer ring.
    pub(crate) fn flags(&self) -> u32 {
        // SAFETY: construction binds this atomic to the live SQ ring mapping.
        unsafe { &*self.flags }.load(atomic::Ordering::Acquire)
    }

    pub(super) fn push<E, const N: usize>(&mut self, entries: &[E; N]) {
        const { assert!(mem::size_of::<E>() == mem::size_of::<sq::Entry>()) };
        const { assert!(mem::align_of::<E>() == mem::align_of::<sq::Entry>()) };
        let start = (self.cursor.tail & self.axis.mask()) as usize;
        let first = if N == 1 {
            1
        } else {
            N.min(self.axis.entries().get() as usize - start)
        };
        // SAFETY: the aggregate capacity check reserves both destination
        // spans, mapped SQEs cannot alias the caller-owned source slice, and
        // `first` bounds both regions. copy_nonoverlapping lets the compiler
        // select the target's optimal fixed-size or vectorized bulk copy.
        unsafe {
            ptr::copy_nonoverlapping(
                entries.as_ptr().cast::<sq::Entry>(),
                self.entries.as_ptr().add(start),
                first,
            );
        }
        let rest = N - first;
        if rest != 0 {
            // SAFETY: the remaining reserved slots wrap exactly once to the
            // start of the power-of-two SQ mapping and do not overlap source.
            unsafe {
                ptr::copy_nonoverlapping(
                    entries.as_ptr().add(first).cast::<sq::Entry>(),
                    self.entries.as_ptr(),
                    rest,
                );
            }
        }
        self.cursor.tail = self
            .cursor
            .tail
            .wrapping_add(capacity::Limit::<N>::fixed::<N>().count().get());
    }

    pub(super) fn entry(&mut self) -> &mut sq::Entry {
        let index = (self.cursor.tail & self.axis.mask()) as usize;
        // SAFETY: the exact one-slot reservation and ring mask prove this slot
        // is free and in bounds. Publication follows complete initialization.
        unsafe { &mut *self.entries.as_ptr().add(index) }
    }

    pub(super) fn advance(&mut self) {
        self.cursor.tail = self.cursor.tail.wrapping_add(1);
    }
}
