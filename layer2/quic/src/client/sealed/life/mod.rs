use crate::client::{
    self, build,
    life::{Admission, Attempt, Table},
    protocol,
};
use crate::conn::{id, life};
use crate::runtime::mux;
use o3::{
    alloc,
    base::cell::region::{self, Identity},
    depot::{array, capacity, heap::keyed, queue::links},
};
use std::{ops, time};

mod endpoint;
pub(in crate::client) use endpoint::Endpoint;
use endpoint::{Live, Phase};

const CONTROL: array::Index<2> = array::Index::at::<0>();
const DATA: array::Index<2> = array::Index::at::<1>();

pub(in crate::client) struct Store<'d, const DOMAIN: u8> {
    table: Table<'d, DOMAIN>,
    reverse: Box<[Option<links::Index>]>,
    pub(in crate::client) active: u32,
}

impl<'d, const DOMAIN: u8> Store<'d, DOMAIN> {
    pub(in crate::client) fn try_new(
        capacity: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        now: time::Instant,
    ) -> Result<Self, build::Error> {
        let rows = keyed::Queues::try_new(capacity, now).map_err(build::Error::Storage)?;
        let reverse = alloc::Global
            .try_repeat(capacity.get(), None)
            .map_err(build::Error::Reverse)?;
        Ok(Self {
            table: Table {
                rows,
                admission: Admission::Open,
            },
            reverse,
            active: 0,
        })
    }

    pub(in crate::client) fn saved(
        &mut self,
        due: &Attempt,
    ) -> Option<&mut Option<life::Reconnect>> {
        let row = self.table.rows.get_mut(due.index.get())?;
        row.is_due(due).then_some(&mut row.reconnect)
    }

    pub(in crate::client) fn defer(
        &mut self,
        due: Attempt,
        backoff: &impl client::Backoff,
        seen: time::Instant,
    ) {
        let Some(mut selected) = Endpoint::reservation(&mut self.table, &due) else {
            return;
        };
        let row = selected.resident();
        match due.retry(backoff, false, seen) {
            Ok((next, at)) => {
                row.attempt = next;
                selected.replace(at);
            }
            Err(failure) => {
                row.reconnect = None;
                row.phase = Phase::Dormant;
                self.end::<1>(Admission::Failed(failure));
            }
        }
    }

    pub(in crate::client) fn bind_due(
        &mut self,
        due: Attempt,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) {
        let Some(mut selected) = Endpoint::reservation(&mut self.table, &due) else {
            return;
        };
        let Some(reverse) = self.reverse.get_mut(handle.index() as usize) else {
            return;
        };
        if reverse.is_some() {
            return;
        }
        selected.resident().phase = Phase::Live(Live::Handshaking, handle);
        selected.remove();
        *reverse = Some(due.index);
    }

    pub(in crate::client) fn bound<'s>(
        &self,
        brand: Identity<'s>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Option<(client::SlotScope<'s>, bool)> {
        let index = (*self.reverse.get(handle.index() as usize)?)?;
        let row = self.table.rows.get(index.get())?;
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
        let row = self.table.rows.get_mut(index.get())?;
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
        let Some(mut selected) = self.table.rows.select(index) else {
            unreachable!("resident");
        };
        let row = selected.resident();
        if matches!(row.phase(handle), Some(Live::Handshaking)) {
            row.phase = Phase::Live(Live::Data, handle);
            selected.move_to_back(DATA);
        }
    }

    pub(in crate::client) fn retire(
        &mut self,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
        backoff: &impl client::Backoff,
        seen: time::Instant,
    ) {
        let Some(reverse) = self.reverse.get_mut(handle.index() as usize) else {
            return;
        };
        let Some(index) = *reverse else { return };
        let Some(mut selected) = self.table.rows.vacant(index) else {
            unreachable!("retry");
        };
        let row = selected.resident();
        let Some(phase) = row.phase(handle) else {
            return;
        };
        *reverse = None;
        let due = Attempt {
            domain: handle.domain().identity(),
            index,
            attempt: row.attempt,
        };
        row.phase = Phase::Control(due.id());
        let retry = if matches!(self.table.admission, Admission::Open) {
            Some(due.retry(backoff, !matches!(phase, Live::Handshaking), seen))
        } else {
            None
        };
        if matches!(phase, Live::Active) {
            self.active -= 1;
        }
        selected.move_to_back(CONTROL);
        match retry {
            Some(Ok((next, at))) => {
                selected.resident().attempt = next;
                selected.insert(at);
            }
            Some(Err(error)) => self.fail(error),
            None => {}
        }
    }

    pub(in crate::client) fn closed<'s>(
        &mut self,
        seed: region::Seed<'s>,
    ) -> Option<client::SlotScope<'s>> {
        let (_, row) = self.table.rows.pop_front(CONTROL)?;
        let Phase::Control(attempt) = row.phase else {
            unreachable!("control");
        };
        row.phase = if matches!(self.table.admission, Admission::Open) {
            Phase::Scheduled
        } else {
            row.reconnect = None;
            Phase::Dormant
        };
        Some(client::SlotScope::mint(attempt, seed))
    }

    pub(in crate::client) fn ready<'s>(
        &mut self,
        seed: region::Seed<'s>,
    ) -> Option<(client::SlotScope<'s>, id::Handle<id::Driver<'d>, DOMAIN>)> {
        let (index, row) = self.table.rows.pop_front(DATA)?;
        let Phase::Live(Live::Data, handle) = row.phase else {
            unreachable!("data");
        };
        self.active += 1;
        row.phase = Phase::Live(Live::Active, handle);
        let attempt = row.attempt.id(
            handle.domain().identity(),
            client::SlotId::from_index(index.raw()),
        );
        Some((client::SlotScope::mint(attempt, seed), handle))
    }

    pub(in crate::client) fn next_due(
        &self,
        domain: id::Domain,
        now: time::Instant,
    ) -> Option<Attempt> {
        let (index, deadline) = self.table.rows.first()?;
        if deadline > now {
            return None;
        }
        let row = self.table.rows.get(index.get())?;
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
        Some(self.table.rows.first()?.1)
    }

    pub(in crate::client) fn seal(&mut self) {
        if matches!(self.table.admission, Admission::Open) {
            self.end::<0>(Admission::Sealed);
        }
    }

    fn end<const DONE: u32>(&mut self, state: Admission) {
        self.table.admission = state;
        if self.table.rows.clear() <= DONE {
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
        match self.table.admission {
            Admission::Open => self.end::<0>(Admission::Failed(failure)),
            Admission::Sealed => self.table.admission = Admission::Failed(failure),
            Admission::Failed(_) => {}
        }
    }

    pub(in crate::client) fn has_events(&self) -> bool {
        !self.table.rows.is_empty(CONTROL) || !self.table.rows.is_empty(DATA)
    }
}

impl<'d, const DOMAIN: u8> ops::Deref for Store<'d, DOMAIN> {
    type Target = Table<'d, DOMAIN>;

    fn deref(&self) -> &Self::Target {
        &self.table
    }
}
