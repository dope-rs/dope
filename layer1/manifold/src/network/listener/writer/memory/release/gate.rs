use dope_core::driver::{
    self, route::{Identity, table}, schedule::ready,
};
use o3::{
    alloc,
    depot::{self, arena::pool::{self, recycle}, queue::indexed::fifo::staged},
};
use crate::network::connection::pool as connections;
use super::{Claim, Lease};

pub(in crate::network::listener) struct Gate<'d, T, ID: Identity> {
    permits: staged::Table<ready::Retained<'d>, (), Lease<T>, connections::raw::Physical<'d, ID>>,
    store: recycle::Store<T>,
    owner: driver::Reference<'d>,
}

impl<'d, T, ID: Identity> Gate<'d, T, ID> {
    pub(in crate::network::listener) fn try_new(
        store: recycle::Store<T>, owner: driver::Reference<'d>, lanes: Option<table::Capacity>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            permits: match lanes {
                Some(capacity) => staged::Table::try_count(capacity),
                None => staged::Table::try_new(0),
            }?,
            store, owner,
        })
    }

    pub(in crate::network::listener) fn member(
        &self, lane: connections::raw::Physical<'d, ID>,
    ) -> Option<staged::Member<'_, ready::Retained<'d>, (), Lease<T>, connections::raw::Physical<'d, ID>>> {
        staged::Member::get(&self.permits, lane)
    }

    /// # Safety
    /// The member belongs to this Gate and its slot is exclusively held.
    pub(in crate::network::listener) unsafe fn claim(
        &self,
        member: staged::Member<'_, ready::Retained<'d>, (), Lease<T>, connections::raw::Physical<'d, ID>>,
        target: ready::Target<'d>,
    ) -> Claim<Lease<T>> {
        let key = target.key();
        match staged::Entry::from_source(unsafe { depot::raw::Proof::new(member) }) {
            staged::Entry::Vacant(entry) => match self.store.take() {
                Some(slot) => Claim::Acquired(Lease { entry: slot.into_raw() }),
                None => {
                    entry.insert(key, ());
                    Claim::Waiting
                }
            },
            staged::Entry::Queued(entry) if *entry.key() == key => Claim::Waiting,
            staged::Entry::Queued(entry) => {
                let (entry, _) = entry.remove();
                entry.insert(key, ());
                Claim::Waiting
            },
            staged::Entry::Parked(entry) => Claim::Acquired(entry.take().1),
        }
    }

    /// # Safety
    /// The member belongs to this Gate and its slot is exclusively held.
    pub(in crate::network::listener) unsafe fn cancel(
        &self,
        member: staged::Member<'_, ready::Retained<'d>, (), Lease<T>, connections::raw::Physical<'d, ID>>,
        target: ready::Target<'d>,
    ) {
        let key = target.key();
        let slot = match staged::Entry::from_source(unsafe { depot::raw::Proof::new(member) }) {
            staged::Entry::Vacant(_) => None,
            staged::Entry::Queued(entry) if *entry.key() == key => {
                entry.clear();
                None
            }
            staged::Entry::Parked(entry) if *entry.key() == key => Some(entry.take().1),
            staged::Entry::Queued(_) | staged::Entry::Parked(_) => None,
        };
        if let Some(slot) = slot { self.wake(slot); }
    }

    pub(in crate::network::listener) fn wake(&self, slot: Lease<T>) {
        loop {
            let Some(entry) = staged::Slot::<_, _, _, staged::Queued, _>::first(unsafe {
                depot::raw::Proof::new(&self.permits)
            }) else {
                drop(unsafe { pool::Unique::from_raw(slot.entry) });
                return;
            };
            let key = *entry.key();
            match self.owner.ready().try_activate(key) {
                Ok(()) => {
                    entry.set_parked(slot);
                    return;
                }
                Err(ready::Stale) => entry.clear(),
            }
        }
    }
}
