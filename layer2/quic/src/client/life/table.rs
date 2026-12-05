use crate::client::life::{
    Capacity, attempt,
    endpoint::{Endpoint, Live, Payload, Phase},
};
use crate::{
    client,
    conn::{id, life},
    errors,
};
use o3::{
    alloc,
    base::cell::region::Identity,
    depot::{heap, queue::links},
};
use std::{
    ptr::{NonNull, drop_in_place},
    time,
};

pub(in crate::client) struct Bound {
    pub(super) index: links::Index,
    pub(super) attempt: client::AttemptState,
    pub(super) phase: Live,
}

impl Bound {
    fn new<'d, const DOMAIN: u8>(
        endpoint: &Endpoint<'d, DOMAIN>,
        index: links::Index,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Option<Self> {
        let (phase, current) = endpoint.live()?;
        if current != handle {
            return None;
        }
        Some(Self {
            index,
            attempt: endpoint.attempt,
            phase,
        })
    }

    pub(in crate::client) fn scope(
        self,
        scope: Identity<'_>,
        domain: id::Domain,
    ) -> client::SlotScope<'_> {
        let slot = client::SlotId::from_index(self.index.raw());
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
    pub(in crate::client) fn bind_due(
        &mut self,
        due: attempt::Attempt,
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

    fn index(&self, handle: id::Handle<id::Driver<'d>, DOMAIN>) -> Option<links::Index> {
        self.reverse.get(handle.index() as usize).copied().flatten()
    }

    fn bound(&self, handle: id::Handle<id::Driver<'d>, DOMAIN>) -> Option<Bound> {
        let index = self.index(handle)?;
        // SAFETY: bind_due records only indices admitted by this table.
        let endpoint = unsafe { self.rows.resident(index) };
        Bound::new(endpoint, index, handle)
    }

    pub(super) fn bound_mut(
        &mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Option<(Bound, &mut Endpoint<'d, DOMAIN>)> {
        let index = self.index(handle)?;
        // SAFETY: this reverse entry was installed from the same table.
        let endpoint = unsafe { self.rows.resident_mut(index) };
        Some((Bound::new(endpoint, index, handle)?, endpoint))
    }

    pub(super) fn retire(&mut self, handle: id::Handle<id::Driver<'d>, DOMAIN>) -> Option<Bound> {
        let reverse = self.reverse.get_mut(handle.index() as usize)?;
        let index = (*reverse)?;
        // SAFETY: bind_due issued this table's index. Clear it only for its exact native generation.
        let bound = Bound::new(unsafe { self.rows.resident(index) }, index, handle)?;
        *reverse = None;
        Some(bound)
    }

    pub(in crate::client) fn reconnect(
        &mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        again: Option<life::Reconnect>,
    ) -> Option<Bound> {
        let (bound, endpoint) = self.bound_mut(handle)?;
        endpoint.reconnect = again;
        Some(bound)
    }

    pub(in crate::client) fn saved(
        &mut self,
        due: &attempt::Attempt,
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
    ) -> Option<attempt::Attempt> {
        let (index, deadline) = unsafe { self.rows.heap_first() }?;
        if *deadline > now {
            return None;
        }
        let endpoint = unsafe { self.rows.resident(*index) };
        if !matches!(endpoint.phase, Phase::Scheduled) {
            return None;
        }
        Some(attempt::Attempt {
            domain,
            slot: client::SlotId::from_index(index.raw()),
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

impl<const DOMAIN: u8> Drop for Table<'_, DOMAIN> {
    fn drop(&mut self) {
        // SAFETY: every resident row is initialized and owns its reconnect state.
        unsafe { drop_in_place(self.rows.values_mut()) };
    }
}
