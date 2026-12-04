use crate::{
    client::{self, build, protocol},
    conn::id,
    runtime::mux,
};
use endpoint::{Live, Payload, Phase};
use o3::{
    base::cell::region::Identity,
    depot::{self, capacity, heap, queue::links},
};
use retry::Retry;
use std::time;

mod due;
mod endpoint;
mod retry;
mod table;
pub(super) mod topology;

pub use table::Table;

type Capacity = capacity::Limit<{ mux::MAX_CONNECTIONS }>;

pub(in crate::client) struct Lifecycle<'d, const DOMAIN: u8, B> {
    pub(in crate::client) endpoints: Table<'d, DOMAIN>,
    control: links::raw::Chain<u32>,
    data: links::raw::Chain<u32>,
    pub(in crate::client) active: u32,
    backoff: B,
    reconnect: bool,
    pub(in crate::client) failure: Option<protocol::Failure>,
}

impl<'d, const DOMAIN: u8, B: client::Backoff> Lifecycle<'d, DOMAIN, B> {
    pub(in crate::client) fn try_new(
        backoff: B,
        capacity: Capacity,
        now: time::Instant,
    ) -> Result<Self, build::Error> {
        Ok(Self {
            endpoints: Table::try_new(capacity, now)?,
            control: links::raw::Chain::new(),
            data: links::raw::Chain::new(),
            active: 0,
            backoff,
            reconnect: true,
            failure: None,
        })
    }

    pub(in crate::client) fn defer_due(
        &mut self,
        scope: Identity<'_>,
        due: due::Due,
        seen: time::Instant,
    ) {
        let Some(index) = endpoint::Endpoint::scheduled(self.endpoints.rows.values(), &due) else {
            return;
        };
        let due::Due {
            domain,
            slot,
            attempt,
        } = due;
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
        let position = unsafe { self.endpoints.rows.position(index) } as usize;
        match result {
            Ok(Retry::Scheduled { next, at }) => {
                unsafe {
                    heap::raw::Source::replace::<true>(
                        &mut self.endpoints.rows,
                        position,
                        (index, at),
                    )
                };
                unsafe { self.endpoints.rows.resident_mut(index) }.attempt = next;
            }
            result @ (Ok(Retry::Dormant) | Err(_)) => {
                unsafe { self.endpoints.rows.resident_mut(index) }.reconnect = None;
                unsafe { heap::raw::Source::remove(&mut self.endpoints.rows, position) };
                unsafe { self.endpoints.rows.resident_mut(index) }.phase = Phase::Dormant;
                if let Err(failure) = result {
                    self.fail(failure);
                }
            }
        }
    }

    pub(in crate::client) fn establish(&mut self, handle: id::Handle<id::Driver<'d>, DOMAIN>) {
        let Some(bound) = self.endpoints.bound(handle) else {
            return;
        };
        if matches!(bound.phase, Live::Handshaking) {
            // SAFETY: a handshaking row is detached and retains this native handle.
            unsafe { depot::raw::Hooks::chain_push(&self.endpoints, &self.data, bound.index) };
            unsafe { self.endpoints.rows.resident_mut(bound.index) }.phase =
                Phase::Live(Live::Data);
        }
    }

    pub(in crate::client) fn close_at(
        &mut self,
        scope: Identity<'_>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        seen: time::Instant,
    ) {
        let Some(table::Bound {
            index,
            phase,
            attempt: previous,
        }) = self.endpoints.bound(handle)
        else {
            return;
        };
        let slot = client::SlotId::from_index(index.get() as u32);
        let restart = !matches!(phase, Live::Handshaking);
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
        self.endpoints.reverse[handle.index() as usize] = None;
        let attempt = previous.id(domain, slot);
        let failure = match plan {
            Ok(Retry::Scheduled { next, at }) => {
                unsafe { self.endpoints.rows.resident_mut(index) }.attempt = next;
                // SAFETY: Handshaking, Data and Active have no heap entry and retain one spare position.
                unsafe { heap::raw::Source::append(&mut self.endpoints.rows, (index, at)) };
                None
            }
            Ok(Retry::Dormant) => None,
            Err(failure) => Some(failure),
        };
        // SAFETY: only Data is linked to the data chain. Preserve that detached hook
        // for its direct transfer; Active and Handshaking are already detached.
        match phase {
            Live::Data => unsafe {
                let detached = depot::raw::Hooks::chain_unlink(&self.endpoints, &self.data, index);
                depot::raw::Hooks::push(&self.endpoints, detached, &self.control);
            },
            Live::Active | Live::Handshaking => {
                if matches!(phase, Live::Active) {
                    self.active -= 1;
                }
                unsafe { depot::raw::Hooks::chain_push(&self.endpoints, &self.control, index) };
            }
        }
        let endpoint = unsafe { self.endpoints.rows.resident_mut(index) };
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
        let endpoint = unsafe { self.endpoints.rows.resident(index) };
        // SAFETY: Only close_at links control rows; its exclusive transition installs this attempt.
        let attempt = unsafe { endpoint.payload.assume_init_ref().attempt };
        let position = unsafe { self.endpoints.rows.position(index) };
        let phase = if position != u32::MAX {
            Phase::Scheduled
        } else {
            unsafe { self.endpoints.rows.resident_mut(index) }.reconnect = None;
            Phase::Dormant
        };
        unsafe { depot::raw::Hooks::chain_pop(&self.endpoints, &self.control, index) };
        unsafe { self.endpoints.rows.resident_mut(index) }.phase = phase;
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
        let endpoint = unsafe { self.endpoints.rows.resident(index) };
        // SAFETY: Only establish links data rows, retaining their bind_due handle until this pop.
        let handle = unsafe { endpoint.payload.assume_init_ref().handle };
        let slot = client::SlotId::from_index(index.get() as u32);
        let attempt = endpoint.attempt.id(handle.domain().identity(), slot);
        unsafe { depot::raw::Hooks::chain_pop(&self.endpoints, &self.data, index) };
        self.active += 1;
        unsafe { self.endpoints.rows.resident_mut(index) }.phase = Phase::Live(Live::Active);
        Some((client::SlotScope::new(scope, attempt), handle))
    }

    pub(in crate::client) fn seal(&mut self) {
        self.reconnect = false;
        for endpoint in self.endpoints.rows.values_mut() {
            if matches!(endpoint.phase, Phase::Scheduled) {
                endpoint.reconnect = None;
                endpoint.phase = Phase::Dormant;
            }
        }
        while heap::raw::Source::len(&self.endpoints.rows) != 0 {
            let last = heap::raw::Source::len(&self.endpoints.rows) - 1;
            // SAFETY: removing the initialized last entry leaves the remaining heap ordered.
            unsafe {
                heap::raw::Source::remove(&mut self.endpoints.rows, last as usize);
            }
        }
    }

    pub(in crate::client) fn fail(&mut self, failure: protocol::Failure) {
        if self.failure.is_none() {
            self.failure = Some(failure);
            self.seal();
        }
    }

    pub(in crate::client) fn has_events(&self) -> bool {
        !self.control.is_empty() || !self.data.is_empty()
    }
}
