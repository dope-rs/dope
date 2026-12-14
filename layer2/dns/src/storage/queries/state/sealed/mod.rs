use std::time;

use o3::mem;

mod active;
pub(in crate::storage::queries) use active::Active;

use crate::{
    lookup::error,
    storage::queries::{
        Entry, ledger,
        ledger::waiting::{Action, Waiting},
        state,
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
        hard: time::Instant,
        step: impl Action,
    ) -> Progress
    where
        F: state::Select,
    {
        let Branch::Active(request) = &mut self.value else {
            return Progress::Active;
        };
        let active = Active {
            request,
            live: &mut reg.live,
        };
        let Some(next) = step.apply::<F, N>(Waiting {
            active,
            phase: &mut self.transaction,
            ids: &mut reg.ids,
            hard,
        }) else {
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
    ) where
        F: state::Select,
    {
        self.advance(
            reg,
            hard,
            Expire {
                entry: self.entry,
                now,
                retry,
            },
        );
    }
}

struct Expire<'s> {
    entry: Entry<'s>,
    now: time::Instant,
    retry: state::Retry,
}

impl Action for Expire<'_> {
    fn apply<F: state::Select, const N: usize>(
        self,
        wait: Waiting<'_, '_>,
    ) -> Option<Branch<(), F, N>> {
        if wait.active.request.deadline > self.now {
            return None;
        }
        match wait.phase.occupied() {
            Some(grant) => wait.ids.release(grant.take().0),
            None => self
                .entry
                .clear(ledger::Pending::id(wait.active.request.stream())),
        }
        Some(
            wait.active
                .failed(self.retry, wait.hard, self.now, error::Kind::Timeout),
        )
    }
}
