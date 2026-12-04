use crate::client::life::{
    Capacity, due,
    endpoint::{Endpoint, Live, Payload, Phase},
};
use crate::{
    client::{self, build},
    conn::{id, life},
    errors,
};
use o3::{
    alloc::{self, BoxSliceExt as _},
    base::cell::region::Identity,
    depot::{self, heap, queue::links},
};
use std::{
    mem::MaybeUninit,
    ptr::{NonNull, drop_in_place},
    time,
};

pub(in crate::client) struct Bound {
    pub(super) index: links::Index,
    pub(super) attempt: client::AttemptState,
    pub(super) phase: Live,
}

impl Bound {
    pub(in crate::client) fn scope(
        self,
        scope: Identity<'_>,
        domain: id::Domain,
    ) -> client::SlotScope<'_> {
        let slot = client::SlotId::from_index(self.index.get() as u32);
        client::SlotScope::new(scope, self.attempt.id(domain, slot))
    }
}

pub struct Table<'d, const DOMAIN: u8> {
    pub(super) rows: alloc::raw::Block<
        heap::raw::Capacity<(links::Index, time::Instant), u32, Endpoint<'d, DOMAIN>, Capacity>,
        u32,
        NonNull<Endpoint<'d, DOMAIN>>,
    >,
    pub(super) reverse: Box<[Option<links::Index>]>,
}

impl<'d, const DOMAIN: u8> Table<'d, DOMAIN> {
    pub(super) fn try_new(capacity: Capacity, now: time::Instant) -> Result<Self, build::Error> {
        let extent = heap::raw::Capacity::<
            (links::Index, time::Instant),
            u32,
            Endpoint<'d, DOMAIN>,
            Capacity,
        >::try_new(capacity)
        .map_err(build::Error::Storage)?;
        let mut memory = alloc::raw::Uninit::try_new(extent).map_err(|error| {
            build::Error::Storage(heap::Error::Allocation {
                capacity,
                layout: alloc::raw::Shape::layout(&extent),
                error,
            })
        })?;
        let (entries, slots, rows, _) = memory.planes_mut();
        for (offset, ((entry, position), row)) in entries
            .iter_mut()
            .zip(slots.iter_mut())
            .zip(rows.iter_mut())
            .enumerate()
        {
            // SAFETY: The admitted capacity excludes the sentinel from every issued index.
            let index = unsafe { <links::Index as depot::raw::Word>::from_offset(offset) };
            entry.write((index, now));
            position.write(offset as u32);
            row.write(Endpoint {
                attempt: client::AttemptState::initial(),
                reconnect: None,
                hook: links::Hook::new(index),
                phase: Phase::Scheduled,
                payload: MaybeUninit::uninit(),
            });
        }
        let rows = NonNull::from(rows).cast::<Endpoint<'d, DOMAIN>>();
        // SAFETY: Every root, reverse position and auxiliary row was initialized in this allocation.
        let entries = unsafe { memory.finish(capacity.get() as u32, rows) };
        let reverse = Box::try_repeat(capacity.get(), None).map_err(build::Error::Reverse)?;
        Ok(Self {
            rows: entries,
            reverse,
        })
    }

    pub(in crate::client) fn bind_due(
        &mut self,
        due: due::Due,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) {
        let Some(index) = Endpoint::scheduled(self.rows.values(), &due) else {
            return;
        };
        let Some(reverse) = self.reverse.get_mut(handle.index() as usize) else {
            return;
        };
        if reverse.is_some() {
            return;
        }
        // SAFETY: the scheduled row retains its heap position until removal.
        let position = unsafe { self.rows.position(index) };
        unsafe { heap::raw::Source::remove(&mut self.rows, position as usize) };
        let endpoint = unsafe { self.rows.resident_mut(index) };
        endpoint.payload.write(Payload { handle });
        endpoint.phase = Phase::Live(Live::Handshaking);
        *reverse = Some(index);
    }

    pub(super) fn bound(&self, handle: id::Handle<id::Driver<'d>, DOMAIN>) -> Option<Bound> {
        let index = self
            .reverse
            .get(handle.index() as usize)
            .copied()
            .flatten()?;
        // SAFETY: bind_due records only indices admitted by this table.
        let endpoint = unsafe { self.rows.resident(index) };
        let (phase, current) = endpoint.live()?;
        if current != handle {
            return None;
        }
        Some(Bound {
            index,
            attempt: endpoint.attempt,
            phase,
        })
    }

    pub(in crate::client) fn reconnect(
        &mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        again: Option<life::Reconnect>,
    ) -> Option<Bound> {
        let bound = self.bound(handle)?;
        // SAFETY: bound authenticated this exact live row and native generation.
        unsafe { self.rows.resident_mut(bound.index) }.reconnect = again;
        Some(bound)
    }

    pub(in crate::client) fn saved(
        &mut self,
        due: &due::Due,
    ) -> Option<&mut Option<life::Reconnect>> {
        let row = self.rows.values_mut().get_mut(due.slot.index() as usize)?;
        match row.phase {
            Phase::Scheduled => Some(&mut row.reconnect),
            _ => None,
        }
    }

    pub(in crate::client) fn next_due(
        &self,
        domain: id::Domain,
        now: time::Instant,
    ) -> Option<due::Due> {
        let (index, deadline) = unsafe { self.rows.heap_first() }?;
        if *deadline > now {
            return None;
        }
        let endpoint = unsafe { self.rows.resident(*index) };
        if !matches!(endpoint.phase, Phase::Scheduled) {
            return None;
        }
        Some(due::Due {
            domain,
            slot: client::SlotId::from_index(index.get() as u32),
            attempt: endpoint.attempt,
        })
    }

    pub(in crate::client) fn next_retry(&self) -> Option<time::Instant> {
        // SAFETY: the heap's nonempty initialized prefix contains its root.
        Some(unsafe { self.rows.heap_first() }?.1)
    }

    pub(in crate::client) fn handle(
        &self,
        slot: client::SlotId,
    ) -> Option<id::Handle<id::Driver<'d>, DOMAIN>> {
        self.rows.values().get(slot.index() as usize)?.handle()
    }

    pub(in crate::client) fn handles(
        &self,
    ) -> impl Iterator<Item = id::Handle<id::Driver<'d>, DOMAIN>> + '_ {
        self.rows.values().iter().filter_map(Endpoint::handle)
    }

    pub fn resolve(
        &self,
        domain: id::Domain,
        attempt: client::AttemptId,
    ) -> Result<id::Handle<id::Driver<'d>, DOMAIN>, errors::Access> {
        if attempt.domain != domain {
            return Err(errors::Access::InvalidHandle);
        }
        let endpoint = self
            .rows
            .values()
            .get(attempt.slot.index() as usize)
            .ok_or(errors::Access::Closed)?;
        let (_, handle) = endpoint.live().ok_or(errors::Access::Closed)?;
        if endpoint.attempt.generation() != attempt.generation {
            return Err(errors::Access::InvalidHandle);
        }
        Ok(handle)
    }

    pub(in crate::client) fn bind<'scope>(
        &self,
        brand: Identity<'scope>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Option<client::SlotScope<'scope>> {
        Some(self.bound(handle)?.scope(brand, handle.domain().identity()))
    }

    pub(in crate::client) fn bind_active<'scope>(
        &self,
        brand: Identity<'scope>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Result<Option<client::SlotScope<'scope>>, errors::Access> {
        let bound = self.bound(handle).ok_or(errors::Access::InvalidHandle)?;
        if !matches!(bound.phase, Live::Active) {
            return Ok(None);
        }
        Ok(Some(bound.scope(brand, handle.domain().identity())))
    }
}

unsafe impl<const DOMAIN: u8> depot::raw::Hooks for Table<'_, DOMAIN> {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        &unsafe { self.rows.resident(index) }.hook
    }
}

impl<const DOMAIN: u8> Drop for Table<'_, DOMAIN> {
    fn drop(&mut self) {
        // SAFETY: every resident row is initialized and owns its reconnect state.
        unsafe { drop_in_place(self.rows.values_mut()) };
    }
}
