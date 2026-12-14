use std::{marker, ptr, sync::atomic};

use dope_sys::ring::cqe;
use o3::{base::num::bounded, depot::queue::ring};

use crate::reactor::cq::{Head, Setup};

pub(super) mod head;

#[derive(Debug)]
pub(crate) struct State(ring::raw::Plane<Cursor>);

#[derive(Debug)]
struct Cursor {
    head: *const atomic::AtomicU32,
    tail: *const atomic::AtomicU32,
    snapshot: u32,
    published: u32,
}

struct Permit<Op>(marker::PhantomData<fn(Op) -> Op>);

impl ring::raw::Access for Cursor {
    type Entry = cqe::Cqe<()>;
    type Permit<Op> = Permit<Op>;
}

impl Cursor {
    fn publish(plane: &mut ring::raw::Plane<Self>) {
        unsafe { (*plane.state.head).store(plane.position, atomic::Ordering::Release) };
        plane.state.published = plane.position;
    }
}

impl State {
    pub(crate) fn new(mapped: Setup) -> Self {
        let (axis, [head, tail], entries) = mapped.into_inner();
        unsafe {
            let start = (*head).load(atomic::Ordering::Relaxed);
            let cursor = Cursor {
                head,
                tail,
                snapshot: (*tail).load(atomic::Ordering::Acquire),
                published: start,
            };
            Self(ring::raw::Plane::new(
                ptr::NonNull::new_unchecked(entries.cast_mut()),
                axis.mask(),
                start,
                cursor,
            ))
        }
    }

    pub(crate) fn publish(&mut self) {
        if self.0.position != self.0.state.published {
            Cursor::publish(&mut self.0);
        }
    }

    pub(crate) fn acquire(&mut self) {
        self.0.state.snapshot = self.end::<true>();
    }

    fn end<const FRESH: bool>(&self) -> u32 {
        if !FRESH {
            return self.0.state.snapshot;
        }
        // SAFETY: the ring mapping owns this live kernel publication atomic.
        unsafe { (*self.0.state.tail).load(atomic::Ordering::Acquire) }
    }

    pub(super) fn len<const FRESH: bool>(&self) -> bounded::raw::U32<0, { u32::MAX }> {
        bounded::raw::U32::clamp(self.end::<FRESH>().wrapping_sub(self.0.position) as usize)
    }

    pub(super) fn front<T, const FRESH: bool>(&mut self) -> Option<Head<'_, T>> {
        let tail = self.end::<FRESH>();
        if self.0.position == tail {
            return None;
        }
        Some(Head {
            slot: self.0.front(Permit(marker::PhantomData)),
            tail,
        })
    }

    pub(crate) fn pop<T>(&mut self) -> Option<cqe::Cqe<T>> {
        let head = self.front::<T, false>()?;
        let entry = head.slot.read();
        head.slot.advance();
        Some(entry)
    }
}
