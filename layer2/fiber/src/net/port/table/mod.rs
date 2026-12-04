use dope::manifold::app::{Maintain, Park};
use crate::context::wake;
use crate::core::driver::route::indices;
use crate::core::driver::route::table;
use crate::core::driver::route::table::conn;
use crate::manifold::app::receive::limits;
use crate::manifold::client::app::request::Requests;
use crate::manifold::client::conn::Id;
use crate::manifold::network::conn::identity;
use crate::net::port;
use crate::net::port::active;
use crate::net::port::entry;
use crate::net::port::state;
use dope::core::driver::route::Identity;
use dope::core::driver::route::KeyTag;
use o3::alloc;
use o3::base::cell::region;
use o3::buffer::resident;
use o3::buffer::storage;
use o3::depot::arena::linked;
use std::cell;
use std::marker;
use std::mem;
use std::ops;
use std::ops::ControlFlow;
use std::ptr;
use std::slice;
pub(crate) mod channel;
pub(super) mod deferred;
pub(super) mod queues;

pub(crate) struct Table<'d, R, E, I: identity::Identity> {
    entries: Entries<'d, E, I>,
    pub(super) recv: port::Queue<'d, R>,
    deferred: deferred::Deferred<I>,
    cleanup: queues::Fifo<I, queues::Cleanup>,
    pub(super) shutting_down: cell::Cell<bool>,
}

impl<'d, R, E, I: identity::Identity> Table<'d, R, E, I> {
    pub(crate) const fn capacity(&self) -> conn::Capacity {
        self.entries.capacity()
    }

    pub(in crate::net) fn retention(&self) -> limits::Retention {
        self.recv.retention()
    }

    pub(crate) fn channel(&self) -> channel::Channel<'_, 'd, R, E, I> {
        channel::Channel { port: self }
    }

    pub(crate) fn activate(&self, token: I, wake: wake::RootWaker<'d>) -> active::Activation {
        self.activate_as(token, Some(wake))
    }

    pub(crate) fn defer(&self, token: I) -> active::Activation {
        self.activate_as(token, None)
    }

    fn activate_as(&self, token: I, wake: Option<wake::RootWaker<'d>>) -> active::Activation {
        let Some(entry) = self.entries.get(token.slot()) else {
            return active::Activation::Rejected;
        };
        if self.shutting_down.get()
            || !entry.cleanup.is_vacant()
            || !entry.deferred.is_vacant()
            || !entry.state.is_empty()
        {
            return active::Activation::Rejected;
        }
        match entry.requests.presence() {
            entry::Presence::Present => return active::Activation::Rejected,
            entry::Presence::Absent => {}
        }
        if state::Change::Retained == entry.state.activate() {
            return active::Activation::Rejected;
        }
        entry.root_wake.set(wake);
        entry.requests.close.set(false);
        entry.drain_waiting.set(false);
        entry.token.set(Some(token));
        active::Activation::Active
    }

    pub(crate) fn drain<ROUTE: Identity>(
        &self,
        token: I,
        requests: &mut Requests<'_, '_, 'd, storage::Shared<resident::State<'d>>, ROUTE>,
    ) {
        use crate::manifold::client::close::{Directive, LocalOrigin, Reason};

        let Some(entry) = queues::Bound::get(&self.entries, token) else {
            return;
        };
        if let Some(staged) = entry.requests.front(&entry.state.send)
            && let Err(reason) = staged.try_admit(requests)
        {
            requests.close(Directive::cut_retry(Reason::Egress(reason)));
        }
        if entry.requests.close.take() {
            requests.close(Directive::reconnect(Reason::Local(LocalOrigin::ApiRequest)));
        }
    }

    pub(in crate::net) fn requests(&self, token: I) -> Option<&entry::Entry<'d, E, I>> {
        let bound = queues::Bound::get(&self.entries, token)?;
        Some(bound.into_parts().1)
    }

    pub(in crate::net) fn pop_deferred(&self) -> Option<(I, &entry::Entry<'d, E, I>)> {
        Some(self.deferred.pop(&self.entries)?.into_parts())
    }

    fn cleanup(
        &self,
        front: queues::Front<'_, 'd, E, I, queues::Cleanup>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        // SAFETY: this original cleanup front retains this port's row.
        let empty = unsafe { self.recv.pop_state(&front.bound.state.input, region) }.1;
        if empty {
            let bound = front.pop();
            bound.drain_waiting.set(false);
            if !self.shutting_down.get() {
                self.deferred.notify(&self.entries, &bound);
            }
        }
    }

    fn shutdown_at(
        &self,
        entry: Shutdown<'_, 'd, E, I>,
        region: &mut region::Token<region::Identity<'d>>,
    ) {
        if !entry.cleanup.is_vacant() {
            entry.advance();
            return;
        }
        let (removed, empty) = {
            // SAFETY: shutdown selected this row from this same port owner.
            let (chunk, empty) = unsafe { self.recv.pop_state(&entry.state.input, region) };
            (chunk.is_some(), empty)
        };
        if removed {
            match (empty, entry.requests.presence()) {
                (true, entry::Presence::Absent) => entry.advance(),
                (false, entry::Presence::Absent | entry::Presence::Present)
                | (true, entry::Presence::Present) => {}
            }
            return;
        }
        entry.requests.close();
        entry.advance();
    }


    pub(crate) fn shutdown(&self) {
        if self.shutting_down.replace(true) {
            return;
        }
        self.entries.close();
    }

    pub(crate) fn progress(&self) -> ControlFlow<()> {
        if self.deferred.is_ready() || self.cleanup.is_ready() || self.entries.is_closing() {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}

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

impl<'d, R, E, I: identity::Identity> Table<'d, R, E, I> {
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
            deferred: deferred::Deferred::new(defer),
            cleanup: queues::Fifo::new(),
            shutting_down: cell::Cell::new(false),
        })
    }
}

impl<'d, R, E, I: identity::Identity> Drop for Table<'d, R, E, I> {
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
        mem::size_of::<Entries<'_, (), Id<'_, KeyTag<0>>>>()
            == mem::size_of::<(
                ptr::NonNull<entry::Entry<'_, (), Id<'_, KeyTag<0>>>>,
                conn::Capacity,
                Option<indices::SlotIndex>,
            )>()
    );
    assert!(
        mem::align_of::<Entries<'_, (), Id<'_, KeyTag<0>>>>()
            == mem::align_of::<ptr::NonNull<entry::Entry<'_, (), Id<'_, KeyTag<0>>>>>()
    );
};

impl<'d, R, E, I: identity::Identity> Maintain<'d> for &Table<'d, R, E, I> {
    fn park(self, Park { work, regions }: Park<'_, '_, 'd>) {
        while let Some(lease) = work.lease() {
            if let Some(front) = self.cleanup.front(&self.entries, |entry| &entry.cleanup) {
                self.cleanup(front, &mut regions.0);
            } else {
                let Some(entry) = self.entries.shutdown() else {
                    return;
                };
                self.shutdown_at(entry, &mut regions.0);
            }
            let _permit = lease.commit();
        }
    }
}
