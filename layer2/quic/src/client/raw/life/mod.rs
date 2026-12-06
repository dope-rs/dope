use crate::client::{
    self, build,
    life::{Admission, Attempt, Table},
    protocol,
};
use crate::conn::{id, life};
use crate::runtime::mux;
use o3::{
    alloc::{self, BoxSliceExt as _},
    base::cell::region::Identity,
    depot::{self, capacity, heap, queue::links},
};
use std::{
    mem::{self, MaybeUninit},
    ops,
    ptr::{self, NonNull},
    time,
};

mod endpoint;
pub(in crate::client) use endpoint::Endpoint;
use endpoint::{Live, Payload, Phase};

pub(in crate::client) struct Store<'d, const DOMAIN: u8> {
    table: Table<'d, DOMAIN>,
    reverse: Box<[Option<links::Index>]>,
    control: links::raw::Chain,
    data: links::raw::Chain,
    pub(in crate::client) active: u32,
}

impl<'d, const DOMAIN: u8> Store<'d, DOMAIN> {
    pub(in crate::client) fn try_new(
        capacity: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        now: time::Instant,
    ) -> Result<Self, build::Error> {
        let extent = heap::raw::Capacity::try_new(capacity).map_err(build::Error::Storage)?;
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
            .zip(slots)
            .zip(rows.iter_mut())
            .enumerate()
        {
            // SAFETY: this capacity excludes the sentinel from every issued index.
            let index = unsafe { <links::Index as depot::raw::Word>::from_offset(offset) };
            entry.write((index, now));
            position.write(index.raw());
            row.write(Endpoint {
                attempt: client::AttemptState::initial(),
                reconnect: None,
                hook: links::Hook::new(index),
                phase: Phase::Scheduled,
                payload: MaybeUninit::uninit(),
            });
        }
        let rows = NonNull::from(rows).cast::<Endpoint<'d, DOMAIN>>();
        // SAFETY: the full heap, reverse positions, and resident rows are initialized.
        let rows = unsafe { memory.finish(capacity.get() as u32, rows) };
        let reverse = Box::try_repeat(capacity.get(), None).map_err(build::Error::Reverse)?;
        Ok(Self {
            table: Table {
                rows,
                admission: Admission::Open,
            },
            reverse,
            control: links::raw::Chain::new(),
            data: links::raw::Chain::new(),
            active: 0,
        })
    }

    pub(in crate::client) fn saved(
        &mut self,
        due: &Attempt,
    ) -> Option<&mut Option<life::Reconnect>> {
        let row = self.table.rows.values_mut().get_mut(due.index.get())?;
        row.is_due(due).then_some(&mut row.reconnect)
    }

    pub(in crate::client) fn defer(
        &mut self,
        due: Attempt,
        backoff: &impl client::Backoff,
        scope: Identity<'_>,
        seen: time::Instant,
    ) {
        let index = due.index;
        let Some((position, row)) = Endpoint::reservation(&mut self.table, &due) else {
            return;
        };
        match due.retry(backoff, scope, false, seen) {
            Ok((next, at)) => {
                row.attempt = next;
                unsafe {
                    heap::raw::Source::replace::<true>(&mut self.table.rows, position, (index, at))
                };
            }
            Err(failure) => {
                row.reconnect = None;
                row.phase = Phase::Dormant;
                unsafe { heap::raw::Source::remove(&mut self.table.rows, position) };
                self.fail(failure);
            }
        }
    }

    pub(in crate::client) fn bind_due(
        &mut self,
        due: Attempt,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) {
        let index = due.index;
        let Some((position, row)) = Endpoint::reservation(&mut self.table, &due) else {
            return;
        };
        let Some(reverse) = self.reverse.get_mut(handle.index() as usize) else {
            return;
        };
        if reverse.is_some() {
            return;
        }
        row.payload.write(Payload { handle });
        row.phase = Phase::Live(Live::Handshaking);
        // SAFETY: the admitted generation occupied this position immediately before binding.
        unsafe { heap::raw::Source::remove(&mut self.table.rows, position) };
        *reverse = Some(index);
    }

    pub(in crate::client) fn bound<'s>(
        &self,
        brand: Identity<'s>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Option<(client::SlotScope<'s>, bool)> {
        let index = (*self.reverse.get(handle.index() as usize)?)?;
        // SAFETY: the native reverse slot contains an index issued by this store.
        let row = unsafe { self.table.rows.resident(index) };
        let phase = row.phase(handle)?;
        let attempt = row.attempt.id(
            handle.domain().identity(),
            client::SlotId::from_index(index.raw()),
        );
        Some((
            client::SlotScope::new(brand, attempt),
            matches!(phase, Live::Active),
        ))
    }

    pub(in crate::client) fn reconnect(
        &mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        again: Option<life::Reconnect>,
    ) -> Option<client::AttemptId> {
        let index = (*self.reverse.get(handle.index() as usize)?)?;
        // SAFETY: bind_due recorded this store's resident index.
        let row = unsafe { self.table.rows.resident_mut(index) };
        row.phase(handle)?;
        row.reconnect = again;
        Some(row.attempt.id(
            handle.domain().identity(),
            client::SlotId::from_index(index.raw()),
        ))
    }

    pub(in crate::client) fn establish(&mut self, handle: id::Handle<id::Driver<'d>, DOMAIN>) {
        let Some(index) = self.reverse.get(handle.index() as usize).copied().flatten() else {
            return;
        };
        // SAFETY: the reverse entry belongs to this store and only handshaking rows are admitted here.
        let row = unsafe { self.table.rows.resident_mut(index) };
        if matches!(row.phase(handle), Some(Live::Handshaking)) {
            row.phase = Phase::Live(Live::Data);
            unsafe { depot::raw::Hooks::chain_push(self, &self.data, index) };
        }
    }

    pub(in crate::client) fn retire(
        &mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        backoff: &impl client::Backoff,
        scope: Identity<'_>,
        seen: time::Instant,
    ) {
        let Some(reverse) = self.reverse.get_mut(handle.index() as usize) else {
            return;
        };
        let Some(index) = *reverse else { return };
        // SAFETY: bind_due installed this index. A stale native generation cannot clear it.
        let row = unsafe { self.table.rows.resident_mut(index) };
        let Some(phase) = row.phase(handle) else {
            return;
        };
        *reverse = None;
        let due = Attempt {
            domain: handle.domain().identity(),
            index,
            attempt: row.attempt,
        };
        row.payload.write(Payload { attempt: due.id() });
        row.phase = Phase::Control;
        let failure = if matches!(self.table.admission, Admission::Open) {
            match due.retry(backoff, scope, !matches!(phase, Live::Handshaking), seen) {
                Ok((next, at)) => {
                    row.attempt = next;
                    // SAFETY: the retired native row owns one free position and has no heap entry.
                    unsafe { heap::raw::Source::append(&mut self.table.rows, (index, at)) };
                    None
                }
                Err(error) => Some(error),
            }
        } else {
            None
        };
        // SAFETY: data is the only linked live phase. Its detached hook transfers directly.
        match phase {
            Live::Data => unsafe {
                let detached = depot::raw::Hooks::chain_unlink(self, &self.data, index);
                depot::raw::Hooks::push(self, detached, &self.control);
            },
            Live::Active | Live::Handshaking => {
                if matches!(phase, Live::Active) {
                    self.active -= 1;
                }
                unsafe { depot::raw::Hooks::chain_push(self, &self.control, index) };
            }
        }
        if let Some(failure) = failure {
            self.fail(failure);
        }
    }

    pub(in crate::client) fn closed<'s>(
        &mut self,
        scope: Identity<'s>,
    ) -> Option<client::SlotScope<'s>> {
        let index = self.control.first()?;
        // SAFETY: retire commits an initialized terminal attempt and links this exact control row.
        unsafe { depot::raw::Hooks::chain_pop(self, &self.control, index) };
        let row = unsafe { self.table.rows.resident_mut(index) };
        let attempt = unsafe { row.payload.assume_init_ref().attempt };
        row.phase = if matches!(self.table.admission, Admission::Open) {
            Phase::Scheduled
        } else {
            row.reconnect = None;
            Phase::Dormant
        };
        Some(client::SlotScope::new(scope, attempt))
    }

    pub(in crate::client) fn ready<'s>(
        &mut self,
        scope: Identity<'s>,
    ) -> Option<(client::SlotScope<'s>, id::Handle<id::Driver<'d>, DOMAIN>)> {
        let index = self.data.first()?;
        // SAFETY: establish commits one data row with its native handle until this pop.
        unsafe { depot::raw::Hooks::chain_pop(self, &self.data, index) };
        let row = unsafe { self.table.rows.resident_mut(index) };
        let handle = unsafe { row.payload.assume_init_ref().handle };
        self.active += 1;
        row.phase = Phase::Live(Live::Active);
        let attempt = row.attempt.id(
            handle.domain().identity(),
            client::SlotId::from_index(index.raw()),
        );
        Some((client::SlotScope::new(scope, attempt), handle))
    }

    pub(in crate::client) fn next_due(
        &self,
        domain: id::Domain,
        now: time::Instant,
    ) -> Option<Attempt> {
        // SAFETY: heap entries are initialized and index the same resident store.
        let &(index, deadline) = unsafe { self.table.rows.heap_first() }?;
        if deadline > now {
            return None;
        }
        let row = unsafe { self.table.rows.resident(index) };
        if !matches!(row.phase, Phase::Scheduled) {
            return None;
        }
        Some(Attempt {
            domain,
            index,
            attempt: row.attempt,
        })
    }

    pub(in crate::client) fn next_retry(&self) -> Option<time::Instant> {
        // SAFETY: the nonempty initialized heap prefix contains the first deadline.
        Some(unsafe { self.table.rows.heap_first() }?.1)
    }

    pub(in crate::client) fn seal(&mut self) {
        if !matches!(self.table.admission, Admission::Open) {
            return;
        }
        self.table.admission = Admission::Sealed;
        if mem::take(&mut self.table.rows.state) == 0 {
            return;
        }
        for row in self.table.rows.values_mut() {
            if matches!(row.phase, Phase::Scheduled) {
                row.reconnect = None;
                row.phase = Phase::Dormant;
            }
        }
    }

    pub(in crate::client) fn fail(&mut self, failure: protocol::Failure) {
        if !matches!(self.table.admission, Admission::Failed(_)) {
            self.seal();
            self.table.admission = Admission::Failed(failure);
        }
    }

    pub(in crate::client) fn has_events(&self) -> bool {
        !self.control.is_empty() || !self.data.is_empty()
    }
}

impl<'d, const DOMAIN: u8> ops::Deref for Store<'d, DOMAIN> {
    type Target = Table<'d, DOMAIN>;

    fn deref(&self) -> &Self::Target {
        &self.table
    }
}

unsafe impl<const DOMAIN: u8> depot::raw::Hooks for Store<'_, DOMAIN> {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        &unsafe { self.table.rows.resident(index) }.hook
    }
}

impl<const DOMAIN: u8> Drop for Store<'_, DOMAIN> {
    fn drop(&mut self) {
        // SAFETY: the initialized resident plane owns all remaining reconnect tokens.
        unsafe { ptr::drop_in_place(self.table.rows.values_mut()) };
    }
}
