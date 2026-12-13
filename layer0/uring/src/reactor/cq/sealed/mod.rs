use std::{marker, num, sync::atomic};

use dope_sys::ring::cqe;

use crate::reactor::{cq::Head, ring};

pub(super) mod head;

#[derive(Debug)]
pub(crate) struct State {
    head: *const atomic::AtomicU32,
    tail: *const atomic::AtomicU32,
    entries: *const cqe::Cqe<()>,
    mask: u32,
    local_head: u32,
    pub(super) available: u32,
}

impl State {
    pub(crate) fn new(mapped: ring::ffi::Mapped<*const cqe::Cqe<()>>) -> Self {
        let (axis, [head, tail], entries) = mapped.into_inner();
        let head_at = unsafe { (*head).load(atomic::Ordering::Relaxed) };
        let tail_at = unsafe { (*tail).load(atomic::Ordering::Acquire) };
        Self {
            head,
            tail,
            entries,
            mask: axis.mask(),
            local_head: head_at,
            available: tail_at.wrapping_sub(head_at),
        }
    }

    pub(crate) fn publish(&self) {
        // SAFETY: construction binds both atomics to this live ring mapping.
        unsafe { (*self.head).store(self.local_head, atomic::Ordering::Release) };
    }

    pub(crate) fn acquire(&mut self) {
        self.available = self.observed();
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.available == 0
    }

    pub(crate) fn observed(&self) -> u32 {
        // SAFETY: the ring mapping owns this live kernel publication atomic.
        let tail = unsafe { (*self.tail).load(atomic::Ordering::Acquire) };
        tail.wrapping_sub(self.local_head)
    }

    pub(super) fn front<T, const FRESH: bool>(&mut self) -> Option<Head<'_, T>> {
        let count = if FRESH {
            self.observed()
        } else {
            self.available
        };
        let ready = num::NonZero::new(count)?;
        Some(Head {
            state: self,
            ready,
            token: marker::PhantomData,
        })
    }

    pub(crate) fn pop<T>(&mut self) -> Option<cqe::Cqe<T>> {
        let head = self.front::<T, false>()?;
        let entry = head.read();
        head.advance();
        Some(entry)
    }
}
