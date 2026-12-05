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
use std::{mem, time};

mod attempt;
mod endpoint;
mod raw;
mod table;
pub(super) mod topology;

pub use table::Table;

type Capacity = capacity::Limit<{ mux::MAX_CONNECTIONS }>;

pub(in crate::client) struct Lifecycle<'d, const DOMAIN: u8, B> {
    pub(in crate::client) endpoints: Table<'d, DOMAIN>,
    control: links::raw::Chain,
    data: links::raw::Chain,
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
            endpoints: raw::allocate(capacity, now)?,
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
        due: attempt::Attempt,
        seen: time::Instant,
    ) {
        let Some(index) = endpoint::Endpoint::scheduled(self.endpoints.rows.values(), &due) else {
            return;
        };
        let result = due.retry(&self.backoff, scope, false, seen);
        let position = unsafe { self.endpoints.rows.position(index) } as usize;
        match result {
            Ok((next, at)) => {
                unsafe {
                    heap::raw::Source::replace::<true>(
                        &mut self.endpoints.rows,
                        position,
                        (index, at),
                    )
                };
                unsafe { self.endpoints.rows.resident_mut(index) }.attempt = next;
            }
            Err(failure) => {
                let endpoint = unsafe { self.endpoints.rows.resident_mut(index) };
                endpoint.reconnect = None;
                endpoint.phase = Phase::Dormant;
                unsafe { heap::raw::Source::remove(&mut self.endpoints.rows, position) };
                self.fail(failure);
            }
        }
    }

    pub(in crate::client) fn establish(&mut self, handle: id::Handle<id::Driver<'d>, DOMAIN>) {
        let Some((bound, endpoint)) = self.endpoints.bound_mut(handle) else {
            return;
        };
        if matches!(bound.phase, Live::Handshaking) {
            endpoint.phase = Phase::Live(Live::Data);
            // SAFETY: a handshaking row is detached and retains this native handle.
            unsafe { depot::raw::Hooks::chain_push(&self.endpoints, &self.data, bound.index) };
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
        }) = self.endpoints.retire(handle)
        else {
            return;
        };
        let slot = client::SlotId::from_index(index.raw());
        let restart = !matches!(phase, Live::Handshaking);
        let domain = handle.domain().identity();
        let due = attempt::Attempt {
            domain,
            slot,
            attempt: previous,
        };
        let attempt = previous.id(domain, slot);
        let failure = if self.reconnect {
            match due.retry(&self.backoff, scope, restart, seen) {
                Ok((next, at)) => {
                    unsafe { self.endpoints.rows.resident_mut(index) }.attempt = next;
                    // SAFETY: the retiring live row has no heap entry and retains one spare position.
                    unsafe { heap::raw::Source::append(&mut self.endpoints.rows, (index, at)) };
                    None
                }
                Err(failure) => Some(failure),
            }
        } else {
            None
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
        // SAFETY: close_at links only this table's terminal rows in control.
        let (_, endpoint) = unsafe { raw::pop(&mut self.endpoints, &self.control) }?;
        // SAFETY: Only close_at links control rows; its exclusive transition installs this attempt.
        let attempt = unsafe { endpoint.payload.assume_init_ref().attempt };
        endpoint.phase = if self.reconnect {
            Phase::Scheduled
        } else {
            endpoint.reconnect = None;
            Phase::Dormant
        };
        Some(client::SlotScope::new(scope, attempt))
    }

    pub(in crate::client) fn settle_ready<'scope>(
        &mut self,
        scope: Identity<'scope>,
    ) -> Option<(
        client::SlotScope<'scope>,
        id::Handle<id::Driver<'d>, DOMAIN>,
    )> {
        // SAFETY: establish links only this table's established rows in data.
        let (index, endpoint) = unsafe { raw::pop(&mut self.endpoints, &self.data) }?;
        // SAFETY: Only establish links data rows, retaining their bind_due handle until this pop.
        let handle = unsafe { endpoint.payload.assume_init_ref().handle };
        let slot = client::SlotId::from_index(index.raw());
        let attempt = endpoint.attempt.id(handle.domain().identity(), slot);
        self.active += 1;
        endpoint.phase = Phase::Live(Live::Active);
        Some((client::SlotScope::new(scope, attempt), handle))
    }

    pub(in crate::client) fn seal(&mut self) {
        self.reconnect = false;
        if mem::take(&mut self.endpoints.rows.state) == 0 {
            return;
        }
        for endpoint in self.endpoints.rows.values_mut() {
            if matches!(endpoint.phase, Phase::Scheduled) {
                endpoint.reconnect = None;
                endpoint.phase = Phase::Dormant;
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
