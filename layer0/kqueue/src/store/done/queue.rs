use dope_sys::io::reactor::complete::Dequeued;
use o3::{alloc, depot::queue::ring};
use std::num::NonZero;

use crate::store::done::{Entry, Event, Vacancy};

/// Owns completion resources until draining binds them to a driver lifetime.
#[repr(transparent)]
pub struct Queue<E> {
    pub(super) pending: ring::Fifo<Entry<E>>,
}

impl<E> Queue<E> {
    pub fn try_new(capacity: NonZero<u32>) -> Result<Self, alloc::Error> {
        use o3::depot::raw::Count as _;
        Ok(Self {
            pending: ring::Fifo::try_new(capacity.count())?,
        })
    }

    pub(crate) fn available(&self) -> usize {
        self.pending.capacity() - self.pending.len()
    }

    pub fn vacant(&mut self) -> Option<Vacancy<'_, E>> {
        self.pending.vacant().map(Vacancy)
    }

    pub fn pop_front(&mut self) -> Option<Dequeued<E>> {
        self.pending.pop_front().map(|entry| {
            if entry.suppressed {
                Dequeued::Reclaim(entry.event)
            } else {
                Dequeued::Emit(entry.event)
            }
        })
    }

    pub fn suppress(&mut self, target: E::Key)
    where
        E: Event,
    {
        for entry in &mut self.pending {
            if entry.event.token() == Some(target) {
                entry.suppressed = true;
            }
        }
    }

    pub fn entries(&self) -> &ring::Fifo<Entry<E>> {
        &self.pending
    }
}
