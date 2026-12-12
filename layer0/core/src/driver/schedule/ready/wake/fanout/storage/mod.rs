//! Fixed-capacity persistent resident subscriptions.
use std::{cell, marker, mem, ops, ptr};

pub use lease::Lease;
use o3::{
    alloc::array,
    base::marker::ThreadBound,
    depot,
    depot::{
        capacity,
        queue::{links, resident},
    },
};

use crate::driver::schedule::ready::wake::fanout::storage;

mod lease;
mod sealed;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(in crate::driver::schedule::ready::wake) struct Key(links::Index);

/// A subscription whose current registry binding rejected an update.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use = "a rejected registration must be handled"]
pub enum Reject {
    Active,
    Full,
}

/// One examined subscriber in the current fan-out epoch.
pub enum Step<W> {
    Idle,
    Item(W),
}

/// Fixed-capacity persistent broadcast state.
/// Registration and cancellation are O(1); `step` examines one resident entry.
pub struct Registry<W> {
    entries: Box<[depot::raw::Node<Entry<W>>]>,
    thread: marker::PhantomData<ThreadBound>,
    links: links::raw::Chain,
    free: links::Free,
    cursor: cell::Cell<Option<links::Index>>,
    epoch: cell::Cell<u64>,
    draining: cell::Cell<u64>,
}

impl<W> Registry<W> {
    pub fn try_new(capacity: usize) -> Result<Self, resident::Error> {
        let capacity = capacity::Count::try_from(capacity).map_err(resident::Error::Capacity)?;
        let mut fill = array::raw::Fill::new(array::raw::Block::try_new(capacity.get(), ())?);
        let entries = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let index = vacant.index() as u32;
                    let next = index + 1;
                    let free = if next < capacity.raw() {
                        next
                    } else {
                        u32::MAX
                    };
                    let entry = Entry {
                        value: resident::raw::Entry::default(),
                        delivered: cell::Cell::new(0),
                    };
                    vacant.insert(depot::raw::Node::vacant(entry, index, free))
                }
                ops::ControlFlow::Break(block) => break block.into_boxed(),
            };
        };
        Ok(Self {
            entries,
            thread: marker::PhantomData,
            links: links::raw::Chain::new(),
            free: links::Free::seeded(capacity.get()),
            cursor: cell::Cell::new(None),
            epoch: cell::Cell::new(0),
            draining: cell::Cell::new(0),
        })
    }

    /// Installs the exact current value and marks the lease current for this epoch.
    pub fn try_keep<'target>(
        &'target self,
        lease: &mut Lease<'target, W>,
        value: W,
    ) -> Result<(), storage::Reject>
    where
        W: Copy,
    {
        match lease.active() {
            Some((active, key)) => {
                if !ptr::eq(active, self) {
                    return Err(storage::Reject::Active);
                }
                sealed::view(active, key).initialize(active.epoch.get(), value);
            }
            None => {
                let key = sealed::insert(self, value)?;
                lease.set(self, key);
            }
        }
        Ok(())
    }

    /// Publishes a new epoch without restarting a partial drain. Publications
    /// during a drain coalesce into its next pass; later registrations skip them.
    pub fn publish(&self) {
        let epoch = self.epoch.get().wrapping_add(2);
        let epoch = if epoch == 0 {
            for entry in self.entries.iter() {
                entry.reset();
            }
            self.draining.set(0);
            2
        } else {
            epoch
        };
        self.epoch.set(epoch);
        if self.cursor.get().is_none() {
            self.draining.set(epoch);
            self.cursor.set(self.links.first());
        }
    }

    /// Examines one current subscriber and returns its installed value.
    /// The cursor and delivery epoch are committed before ownership is returned.
    pub fn step(&self) -> Option<Step<W>> {
        if self.cursor.get().is_none() && self.draining.get() != self.epoch.get() {
            self.draining.set(self.epoch.get());
            self.cursor.set(self.links.first());
        }
        let index = self.cursor.get()?;
        let view = sealed::view(self, Key(index));
        self.cursor.set(view.hook().next_index());
        Some(sealed::step(&view, self.draining.get()))
    }

    pub fn has_pending(&self) -> bool {
        self.cursor.get().is_some() || self.draining.get() != self.epoch.get()
    }
}

const _: () = assert!(mem::size_of::<Registry<u64>>() == 6 * mem::size_of::<usize>());

const PRESENT: u64 = 1;

struct Entry<W> {
    value: resident::raw::Entry<W>,
    delivered: cell::Cell<u64>,
}

impl<W> Entry<W> {
    fn initialize(&self, epoch: u64, value: W)
    where
        W: Copy,
    {
        self.value.initialize(value);
        self.delivered.set(epoch | PRESENT);
    }

    fn reset(&self) {
        self.delivered.set(self.delivered.get() & PRESENT);
    }
}
