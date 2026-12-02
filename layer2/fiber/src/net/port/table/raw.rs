use std::{cell, marker, mem, ops, ptr, slice};

use dope::core::driver::route::KeyTag;
use o3::{alloc, base::cell::region, depot::arena::linked};

use crate::{
    core::driver::route::{
        indices,
        table::{self, conn},
    },
    manifold::{client::conn::Id, network::connection::identity},
    net::port::{self, entry},
};

/// Stable rows in the table's backing, with its exact domain and shutdown cursor.
pub(in crate::net::port::table) struct Entries<'d, E, I: identity::Identity> {
    items: ptr::NonNull<entry::Entry<'d, E, I>>,
    capacity: conn::Capacity,
    shutdown: cell::Cell<Option<indices::SlotIndex>>,
}

/// One shutdown entry borrowed from the owner that selected it.
pub(in crate::net::port::table) struct Shutdown<'a, 'd, E, I: identity::Identity> {
    entries: &'a Entries<'d, E, I>,
    slot: indices::SlotIndex,
    entry: &'a entry::Entry<'d, E, I>,
}

impl<'d, R, E, I: identity::Identity> super::Table<'d, R, E, I> {
    pub(in crate::net) fn try_new(
        plan: port::Plan,
        defer: bool,
        _: &region::Token<region::Identity<'d>>,
    ) -> Result<Self, alloc::Error> {
        let capacity = plan.connections();
        let nodes = linked::raw::Capacity::<port::Chunk<R>>::new(plan.slots.get())?;
        let bundle = nodes
            .bundle()
            .try_tail::<entry::Entry<'d, E, I>>(capacity.count().get() as usize)?;
        let fields = bundle.try_allocate()?;
        let items = fields.tail();
        for index in 0..capacity.count().get() as usize {
            // SAFETY: the admitted tail initializes each row once before publication.
            unsafe { items.add(index).write(entry::Entry::default()) };
        }
        Ok(Self {
            entries: Entries {
                items,
                capacity,
                shutdown: cell::Cell::new(None),
            },
            recv: port::Queue {
                // SAFETY: this root retains the distinct admitted lazy node region.
                storage: unsafe { nodes.bind(fields.prior().root()) },
                shared: cell::Cell::new(plan.shared),
                region: marker::PhantomData,
                receive: plan.receive,
            },
            deferred: super::deferred::Deferred::new(defer),
            cleanup: super::queues::Fifo::new(),
            shutting_down: cell::Cell::new(false),
        })
    }
}

impl<'d, R, E, I: identity::Identity> Drop for super::Table<'d, R, E, I> {
    fn drop(&mut self) {
        let count = self.entries.capacity.count().get() as usize;
        // SAFETY: terminal ownership ends every row and node loan before backing return.
        unsafe {
            ptr::drop_in_place(ptr::slice_from_raw_parts_mut(
                self.entries.items.as_ptr(),
                count,
            ));
            self.recv.storage.drop_values();
            let bundle = self
                .recv
                .storage
                .capacity()
                .bundle()
                .tail::<entry::Entry<'d, E, I>>(count);
            bundle.deallocate(self.recv.storage.pointer().cast());
        }
    }
}

impl<'d, E, I: identity::Identity> Entries<'d, E, I> {
    fn items(&self) -> &[entry::Entry<'d, E, I>] {
        // SAFETY: the table initializes and retains this exact row extent.
        unsafe { slice::from_raw_parts(self.items.as_ptr(), self.capacity.count().get() as usize) }
    }

    pub(in crate::net::port::table) const fn capacity(&self) -> conn::Capacity {
        self.capacity
    }

    pub(in crate::net::port::table) fn get(
        &self,
        slot: indices::SlotIndex,
    ) -> Option<&entry::Entry<'d, E, I>> {
        self.items().get(slot.index().get() as usize)
    }

    pub(in crate::net::port::table) fn close(&self) {
        self.shutdown.set(Some(indices::SlotIndex::ZERO));
    }

    pub(in crate::net::port::table) fn is_closing(&self) -> bool {
        self.shutdown.get().is_some()
    }

    pub(in crate::net::port::table) fn shutdown(&self) -> Option<Shutdown<'_, 'd, E, I>> {
        let slot = self.shutdown.get()?;
        // SAFETY: construction gives this owner exactly capacity entries and
        // capacity is nonzero. Its cursor starts at ZERO; only Shutdown::advance
        // changes it, using this same immutable capacity. No external index can
        // enter this cursor or replace the retained entry slice.
        let entry = unsafe { self.items().get_unchecked(slot.index().get() as usize) };
        Some(Shutdown {
            entries: self,
            slot,
            entry,
        })
    }

    /// Returns an entry for a slot already proven live by a queue link.
    ///
    /// # Safety
    /// `slot` must be one of this table's live queue identities.
    pub(in crate::net::port::table) unsafe fn bind(
        &self,
        slot: indices::SlotIndex,
    ) -> &entry::Entry<'d, E, I> {
        unsafe { self.items().get_unchecked(slot.index().get() as usize) }
    }
}

impl<E, I: identity::Identity> Shutdown<'_, '_, E, I> {
    pub(in crate::net::port::table) fn advance(self) {
        let slots = table::Capacity::from(self.entries.capacity);
        self.entries.shutdown.set(slots.next(self.slot));
    }
}

impl<'d, E, I: identity::Identity> ops::Deref for Shutdown<'_, 'd, E, I> {
    type Target = entry::Entry<'d, E, I>;

    fn deref(&self) -> &Self::Target {
        self.entry
    }
}

const _: () = {
    assert!(
        mem::size_of::<Entries<'static, (), Id<'static, KeyTag<0>>>>()
            == mem::size_of::<(
                ptr::NonNull<entry::Entry<'static, (), Id<'static, KeyTag<0>>>>,
                conn::Capacity,
                Option<indices::SlotIndex>,
            )>()
    );
    assert!(
        mem::align_of::<Entries<'static, (), Id<'static, KeyTag<0>>>>()
            == mem::align_of::<ptr::NonNull<entry::Entry<'static, (), Id<'static, KeyTag<0>>>>>()
    );
};
