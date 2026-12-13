use std::time;

use o3::mem;

mod active;
pub(in crate::storage::queries) use active::Active;

use crate::{
    lookup::error,
    storage::queries::{
        Entry, ledger, state,
        state::{Branch, Request},
        tx,
    },
};

pub(in crate::storage::queries) enum Progress {
    Active,
    Finished,
}

pub(in crate::storage::queries) struct Row<'s, F, const N: usize> {
    pub(in crate::storage::queries) value: Branch<Request<'s>, F, N>,
    entry: Entry<'s>,
    pub(in crate::storage::queries) transaction: mem::raw::Storage<tx::Lease<'s>>,
}

impl<'s, F, const N: usize> Row<'s, F, N> {
    pub(in crate::storage::queries::state) fn entry(&self) -> Entry<'s> {
        self.entry
    }

    pub(in crate::storage::queries::state) fn new(entry: Entry<'s>, request: Request<'s>) -> Self {
        entry.set(ledger::Pending::id(request.stream()));
        Self {
            entry,
            value: Branch::Active(request),
            transaction: mem::raw::Storage::new(()),
        }
    }

    pub(in crate::storage::queries) fn retire(&mut self, reg: &mut ledger::Registry<'s>) {
        if let Branch::Active(request) = &mut self.value {
            let lease = self.transaction.occupied().map(|grant| grant.take().0);
            if lease.is_none() {
                self.entry.clear(ledger::Pending::id(request.stream()));
            }
            request.release(&mut reg.live);
            if let Some(lease) = lease {
                reg.ids.release(lease);
            }
        }
        self.value = Branch::Empty;
    }

    pub(in crate::storage::queries) fn fail_stream(
        &mut self,
        cause: error::Kind,
        reg: &mut ledger::Registry<'s>,
    ) {
        if self.value.is_stream() {
            self.retire(reg);
            self.value = Branch::Failed(cause);
        }
    }

    pub(in crate::storage::queries) fn advance(
        &mut self,
        reg: &mut ledger::Registry<'s>,
        step: impl FnOnce(
            Active<'_, 's>,
            &mut mem::raw::Storage<tx::Lease<'s>>,
            &mut tx::Table<'s>,
        ) -> Option<Branch<(), F, N>>,
    ) -> Progress {
        let Branch::Active(request) = &mut self.value else {
            return Progress::Active;
        };
        let active = Active {
            request,
            live: &mut reg.live,
        };
        let Some(next) = step(active, &mut self.transaction, &mut reg.ids) else {
            return Progress::Active;
        };
        let end = match next {
            Branch::Active(()) => {
                self.entry.set(ledger::Pending::id(request.stream()));
                return Progress::Active;
            }
            Branch::Done(values, until) => Branch::Done(values, until),
            Branch::Failed(cause) => Branch::Failed(cause),
            Branch::Empty => Branch::Empty,
        };
        request.release(&mut reg.live);
        self.value = end;
        Progress::Finished
    }

    pub(in crate::storage::queries) fn expire(
        &mut self,
        now: time::Instant,
        hard: time::Instant,
        retry: state::Retry,
        reg: &mut ledger::Registry<'s>,
    ) {
        let entry = self.entry;
        self.advance(reg, |active, grant, ids| {
            if active.request.deadline > now {
                return None;
            }
            match grant.occupied() {
                Some(grant) => ids.release(grant.take().0),
                None => entry.clear(ledger::Pending::id(active.request.stream())),
            }
            Some(active.failed(retry, hard, now, error::Kind::Timeout))
        });
    }
}
