use o3::base::cell::region::Identity;

use std::{mem::MaybeUninit, time};

use super::{Bound, Capacity, Lifecycle, due, endpoint, retry::Retry};
use crate::{
    client::{self, build, protocol},
    conn::{id, life},
    errors,
};
use endpoint::{Live, Payload, Phase};
use o3::{
    alloc::{self, BoxSliceExt as _},
    base::marker::ThreadBound,
    depot::{self, heap, queue::links},
};

impl<'d, const DOMAIN: u8, B: client::Backoff> Lifecycle<'d, DOMAIN, B> {
    pub(in crate::client) fn try_new(
        backoff: B,
        capacity: Capacity,
        now: time::Instant,
    ) -> Result<Self, build::Error> {
        let extent = heap::raw::Capacity::<
            (links::Index, time::Instant),
            u32,
            endpoint::Endpoint<'d, DOMAIN>,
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
        let (entries, positions, rows, _) = memory.planes_mut();
        for (offset, ((entry, position), row)) in entries
            .iter_mut()
            .zip(positions.iter_mut())
            .zip(rows.iter_mut())
            .enumerate()
        {
            // The admitted capacity excludes the sentinel from every issued index.
            let index = unsafe { <links::Index as depot::raw::Word>::from_offset(offset) };
            entry.write((index, now));
            position.write(offset as u32);
            row.write(endpoint::Endpoint {
                attempt: client::AttemptState::initial(),
                reconnect: None,
                hook: links::Hook::new(index),
                phase: Phase::Scheduled,
                payload: MaybeUninit::uninit(),
            });
        }
        let rows = std::ptr::NonNull::from(rows).cast::<endpoint::Endpoint<'d, DOMAIN>>();
        // Every root, reverse position and auxiliary row was initialized in this allocation.
        let entries = unsafe { memory.finish(capacity.get() as u32, rows) };
        let reverse = Box::try_repeat(capacity.get(), None).map_err(build::Error::Reverse)?;
        Ok(Self {
            endpoints: entries,
            control: links::raw::Chain::new(),
            data: links::raw::Chain::new(),
            active: 0,
            _thread: ThreadBound::NEW,
            handle_to_endpoint: reverse,
            backoff,
            reconnect: true,
            failure: None,
        })
    }

    pub(in crate::client) fn bind_due(
        &mut self,
        due: due::Due,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) {
        let due::Due { slot, attempt, .. } = due;
        let index = slot.index() as usize;
        let Some(endpoint) = self.endpoints.values().get(index) else {
            return;
        };
        if !matches!(endpoint.phase, Phase::Scheduled) || endpoint.attempt != attempt {
            return;
        }
        let Some(reverse) = self.handle_to_endpoint.get_mut(handle.index() as usize) else {
            return;
        };
        if reverse.is_some() {
            return;
        }
        let (_, _, positions) = self.endpoints.parts_mut();
        let position = unsafe { *positions.get_unchecked(index) };
        // Scheduled retains its initialized heap member through this operation.
        unsafe { heap::raw::Source::remove(&mut self.endpoints, position as usize) };
        let endpoint = unsafe { self.endpoints.values_mut().get_unchecked_mut(index) };
        endpoint.payload.write(Payload { handle });
        endpoint.phase = Phase::Live(Live::Handshaking);
        *reverse = Some(slot);
    }

    pub(in crate::client) fn defer_due(
        &mut self,
        scope: Identity<'_>,
        due: due::Due,
        seen: time::Instant,
    ) {
        let due::Due {
            domain,
            slot,
            attempt,
        } = due;
        let offset = slot.index() as usize;
        let Some(endpoint) = self.endpoints.values().get(offset) else {
            return;
        };
        if !matches!(endpoint.phase, Phase::Scheduled) || endpoint.attempt != attempt {
            return;
        }
        let result = Retry::try_new(
            &self.backoff,
            self.reconnect,
            scope.reborrow(),
            domain,
            slot,
            attempt,
            false,
            seen,
        );
        let (_, _, positions) = self.endpoints.parts_mut();
        let position = unsafe { *positions.get_unchecked(offset) } as usize;
        match result {
            Ok(Retry::Scheduled { next, at }) => {
                let index = unsafe { <links::Index as depot::raw::Word>::from_offset(offset) };
                unsafe {
                    heap::raw::Source::replace::<true>(&mut self.endpoints, position, (index, at))
                };
                unsafe { self.endpoints.values_mut().get_unchecked_mut(offset) }.attempt = next;
            }
            result @ (Ok(Retry::Dormant) | Err(_)) => {
                unsafe { self.endpoints.values_mut().get_unchecked_mut(offset) }.reconnect = None;
                unsafe { heap::raw::Source::remove(&mut self.endpoints, position) };
                unsafe { self.endpoints.values_mut().get_unchecked_mut(offset) }.phase =
                    Phase::Dormant;
                if let Err(failure) = result {
                    self.fail(failure);
                }
            }
        }
    }

    pub(in crate::client) fn establish(&mut self, handle: id::Handle<id::Driver<'d>, DOMAIN>) {
        let Some(slot) = self
            .handle_to_endpoint
            .get(handle.index() as usize)
            .copied()
            .flatten()
        else {
            return;
        };
        let offset = slot.index() as usize;
        let Some(endpoint) = self.endpoints.values().get(offset) else {
            return;
        };
        if !matches!(endpoint.phase, Phase::Live(Live::Handshaking)) {
            return;
        }
        // bind_due initialized this live row before publishing its handle.
        if unsafe { endpoint.payload.assume_init_ref().handle } != handle {
            return;
        }
        let index = unsafe { <links::Index as depot::raw::Word>::from_offset(offset) };
        unsafe { <Self as depot::raw::Hooks>::chain_push(self, &self.data, index) };
        unsafe { self.endpoints.values_mut().get_unchecked_mut(offset) }.phase =
            Phase::Live(Live::Data);
    }

    pub(in crate::client) fn reconnect<'scope>(
        &mut self,
        scope: Identity<'scope>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        again: Option<life::Reconnect>,
    ) -> Option<client::SlotScope<'scope>> {
        let bound = self.index(handle)?;
        let endpoint = unsafe {
            self.endpoints
                .values_mut()
                .get_unchecked_mut(bound.slot.index() as usize)
        };
        endpoint.reconnect = again;
        Some(client::SlotScope::new(
            scope,
            bound.attempt.id(handle.domain().identity(), bound.slot),
        ))
    }

    pub(in crate::client) fn take_again(&mut self, due: &due::Due) -> Option<life::Reconnect> {
        let endpoint = self
            .endpoints
            .values_mut()
            .get_mut(due.slot.index() as usize)?;
        if !matches!(endpoint.phase, Phase::Scheduled) {
            return None;
        }
        endpoint.reconnect.take()
    }

    pub(in crate::client) fn put_again(&mut self, due: &due::Due, again: life::Reconnect) {
        let Some(endpoint) = self
            .endpoints
            .values_mut()
            .get_mut(due.slot.index() as usize)
        else {
            return;
        };
        if !matches!(endpoint.phase, Phase::Scheduled) || endpoint.reconnect.is_some() {
            return;
        }
        endpoint.reconnect = Some(again);
    }

    pub(in crate::client) fn close_at(
        &mut self,
        scope: Identity<'_>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        seen: time::Instant,
    ) {
        let Some(slot) = self
            .handle_to_endpoint
            .get(handle.index() as usize)
            .copied()
            .flatten()
        else {
            return;
        };
        let offset = slot.index() as usize;
        let Some(endpoint) = self.endpoints.values().get(offset) else {
            return;
        };
        let Phase::Live(phase) = endpoint.phase else {
            return;
        };
        // Every Live phase retains the handle installed by bind_due.
        if unsafe { endpoint.payload.assume_init_ref().handle } != handle {
            return;
        }
        let restart = !matches!(phase, Live::Handshaking);
        let previous = endpoint.attempt;
        let domain = handle.domain().identity();
        let plan = Retry::try_new(
            &self.backoff,
            self.reconnect,
            scope.reborrow(),
            domain,
            slot,
            previous,
            restart,
            seen,
        );
        self.handle_to_endpoint[handle.index() as usize] = None;
        let attempt = previous.id(domain, slot);
        let index = unsafe { <links::Index as depot::raw::Word>::from_offset(offset) };
        let failure = match plan {
            Ok(Retry::Scheduled { next, at }) => {
                unsafe { self.endpoints.values_mut().get_unchecked_mut(offset) }.attempt = next;
                // Handshaking, Data and Active have no heap entry and retain one spare position.
                unsafe { heap::raw::Source::append(&mut self.endpoints, (index, at)) };
                None
            }
            Ok(Retry::Dormant) => None,
            Err(failure) => Some(failure),
        };
        match phase {
            Live::Data => {
                drop(unsafe { <Self as depot::raw::Hooks>::chain_unlink(self, &self.data, index) });
            }
            Live::Active => self.active -= 1,
            Live::Handshaking => {}
        }
        unsafe { <Self as depot::raw::Hooks>::chain_push(self, &self.control, index) };
        let endpoint = unsafe { self.endpoints.values_mut().get_unchecked_mut(offset) };
        endpoint.payload.write(Payload { attempt });
        endpoint.phase = Phase::Control;
        if let Some(failure) = failure {
            self.fail(failure);
        }
    }

    pub(in crate::client) fn settle_close<'scope>(
        &mut self,
        scope: Identity<'scope>,
    ) -> Option<client::SlotScope<'scope>> {
        let index = self.control.first()?;
        let endpoint = unsafe { self.endpoints.values().get_unchecked(index.get()) };
        // Only close_at links control rows; its exclusive transition installs this attempt.
        let attempt = unsafe { endpoint.payload.assume_init_ref().attempt };
        let position = unsafe { *self.endpoints.tail().get_unchecked(index.get()) };
        let phase = if position != u32::MAX {
            Phase::Scheduled
        } else {
            unsafe { self.endpoints.values_mut().get_unchecked_mut(index.get()) }.reconnect = None;
            Phase::Dormant
        };
        drop(unsafe { <Self as depot::raw::Hooks>::chain_pop(self, &self.control, index) });
        unsafe { self.endpoints.values_mut().get_unchecked_mut(index.get()) }.phase = phase;
        Some(client::SlotScope::new(scope, attempt))
    }

    pub(in crate::client) fn settle_ready<'scope>(
        &mut self,
        scope: Identity<'scope>,
    ) -> Option<(
        client::SlotScope<'scope>,
        id::Handle<id::Driver<'d>, DOMAIN>,
    )> {
        let index = self.data.first()?;
        let endpoint = unsafe { self.endpoints.values().get_unchecked(index.get()) };
        // Only establish links data rows, retaining their bind_due handle until this pop.
        let handle = unsafe { endpoint.payload.assume_init_ref().handle };
        let slot = client::SlotId::from_index(index.get() as u32);
        let attempt = endpoint.attempt.id(handle.domain().identity(), slot);
        drop(unsafe { <Self as depot::raw::Hooks>::chain_pop(self, &self.data, index) });
        self.active += 1;
        unsafe { self.endpoints.values_mut().get_unchecked_mut(index.get()) }.phase =
            Phase::Live(Live::Active);
        Some((client::SlotScope::new(scope, attempt), handle))
    }

    pub(in crate::client) fn seal(&mut self) {
        self.reconnect = false;
        for offset in 0..self.endpoints.values().len() {
            let endpoint = unsafe { self.endpoints.values_mut().get_unchecked_mut(offset) };
            if matches!(endpoint.phase, Phase::Scheduled) {
                endpoint.reconnect = None;
                endpoint.phase = Phase::Dormant;
            }
        }
        // Controls keep their close event; removing the heap makes them Empty.
        while heap::raw::Source::len(&self.endpoints) != 0 {
            let last = heap::raw::Source::len(&self.endpoints) - 1;
            unsafe { *heap::raw::Source::len_mut(&mut self.endpoints) = last };
            let (_, entries, positions) = self.endpoints.parts_mut();
            let entry = unsafe { entries.get_unchecked_mut(last as usize) };
            let index = unsafe { entry.assume_init_ref() }.0;
            unsafe {
                *positions.get_unchecked_mut(index.get()) = u32::MAX;
            }
        }
    }

    pub(in crate::client) const fn failure(&self) -> Option<protocol::Failure> {
        self.failure
    }

    pub(in crate::client) fn fail(&mut self, failure: protocol::Failure) {
        if self.failure.is_none() {
            self.failure = Some(failure);
            self.seal();
        }
    }

    fn index(&self, handle: id::Handle<id::Driver<'d>, DOMAIN>) -> Option<Bound> {
        let slot = self
            .handle_to_endpoint
            .get(handle.index() as usize)
            .copied()
            .flatten()?;
        let endpoint = self.endpoints.values().get(slot.index() as usize)?;
        let Phase::Live(phase) = endpoint.phase else {
            return None;
        };
        let current = unsafe { endpoint.payload.assume_init_ref().handle };
        if current != handle {
            return None;
        }
        Some(Bound {
            slot,
            attempt: endpoint.attempt,
            active: matches!(phase, Live::Active),
        })
    }

    pub(in crate::client) fn len(&self) -> usize {
        self.endpoints.values().len()
    }

    pub(in crate::client) fn live(&self) -> usize {
        self.active as usize
    }

    pub(in crate::client) fn next_due(
        &self,
        domain: id::Domain,
        now: time::Instant,
    ) -> Option<due::Due> {
        if heap::raw::Source::len(&self.endpoints) == 0 {
            return None;
        }
        let (index, deadline) =
            unsafe { self.endpoints.as_ref().get_unchecked(0).assume_init_ref() };
        if *deadline > now {
            return None;
        }
        let endpoint = unsafe { self.endpoints.values().get_unchecked(index.get()) };
        if !matches!(endpoint.phase, Phase::Scheduled) {
            return None;
        }
        Some(due::Due {
            domain,
            slot: client::SlotId::from_index(index.get() as u32),
            attempt: endpoint.attempt,
        })
    }

    pub(in crate::client) fn handle(
        &self,
        slot: client::SlotId,
    ) -> Option<id::Handle<id::Driver<'d>, DOMAIN>> {
        self.handle_at(slot.index() as usize)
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
            .endpoints
            .values()
            .get(attempt.slot.index() as usize)
            .ok_or(errors::Access::Closed)?;
        if !matches!(endpoint.phase, Phase::Live(_)) {
            return Err(errors::Access::Closed);
        }
        let handle = unsafe { endpoint.payload.assume_init_ref().handle };
        if endpoint.attempt.generation() != attempt.generation {
            return Err(errors::Access::InvalidHandle);
        }
        Ok(handle)
    }

    pub(in crate::client) fn handle_at(
        &self,
        index: usize,
    ) -> Option<id::Handle<id::Driver<'d>, DOMAIN>> {
        let endpoint = self.endpoints.values().get(index)?;
        if !matches!(endpoint.phase, Phase::Live(_)) {
            return None;
        }
        Some(unsafe { endpoint.payload.assume_init_ref().handle })
    }

    pub(in crate::client) fn bind<'scope>(
        &self,
        brand: Identity<'scope>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Option<client::SlotScope<'scope>> {
        let bound = self.index(handle)?;
        let attempt = bound.attempt.id(handle.domain().identity(), bound.slot);
        Some(client::SlotScope::new(brand, attempt))
    }

    pub(in crate::client) fn bind_active<'scope>(
        &self,
        brand: Identity<'scope>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Result<Option<client::SlotScope<'scope>>, errors::Access> {
        let bound = self.index(handle).ok_or(errors::Access::InvalidHandle)?;
        if !bound.active {
            return Ok(None);
        }
        let attempt = bound.attempt.id(handle.domain().identity(), bound.slot);
        Ok(Some(client::SlotScope::new(brand, attempt)))
    }

    pub(in crate::client) fn has_events(&self) -> bool {
        !self.control.is_empty() || !self.data.is_empty()
    }

    pub(in crate::client) fn next_retry(&self) -> Option<time::Instant> {
        if heap::raw::Source::len(&self.endpoints) == 0 {
            return None;
        }
        Some(unsafe { self.endpoints.as_ref().get_unchecked(0).assume_init_ref() }.1)
    }
}

unsafe impl<const DOMAIN: u8, B> depot::raw::Hooks for Lifecycle<'_, DOMAIN, B> {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        &unsafe { self.endpoints.values().get_unchecked(index.get()) }.hook
    }
}

impl<const DOMAIN: u8, B> Drop for Lifecycle<'_, DOMAIN, B> {
    fn drop(&mut self) {
        // All rows remain initialized; their only owned field is reconnect.
        unsafe { std::ptr::drop_in_place(self.endpoints.values_mut()) };
    }
}
