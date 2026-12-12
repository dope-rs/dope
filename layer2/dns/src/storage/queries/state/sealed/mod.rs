use std::time;

mod active;
pub(in crate::storage::queries) use active::Active;

use crate::{
    lookup::error,
    storage::queries::{Entry, ledger, state, tx},
};

pub(in crate::storage::queries) struct Row<'s, F, const N: usize> {
    pub(in crate::storage::queries) value: state::Branch<state::Request<'s>, F, N>,
    entry: Entry<'s>,
    transaction: Option<tx::Lease<'s>>,
}

impl<'s, F, const N: usize> Row<'s, F, N> {
    pub(in crate::storage::queries::state) fn entry(&self) -> Entry<'s> {
        self.entry
    }

    pub(in crate::storage::queries::state) fn new(
        entry: Entry<'s>,
        request: state::Request<'s>,
    ) -> Self {
        entry.set(ledger::Pending::id(request.stream()));
        Self {
            entry,
            value: state::Branch::Active(request),
            transaction: None,
        }
    }

    pub(in crate::storage::queries) fn retire(&mut self, reg: &mut ledger::Registry<'s>) {
        if let state::Branch::Active(request) = &mut self.value {
            let lease = self.transaction.take();
            if lease.is_none() {
                self.entry.clear(ledger::Pending::id(request.stream()));
            }
            request.release(&mut reg.live);
            if let Some(lease) = lease {
                reg.ids.release(lease);
            }
        }
        self.value = state::Branch::Empty;
    }

    pub(in crate::storage::queries) fn fail_stream(
        &mut self,
        cause: error::Kind,
        reg: &mut ledger::Registry<'s>,
    ) {
        if self.value.is_stream() {
            self.retire(reg);
            self.value = state::Branch::Failed(cause);
        }
    }

    pub(in crate::storage::queries) fn expire(
        &mut self,
        now: time::Instant,
        hard: time::Instant,
        retry: state::Retry,
        reg: &mut ledger::Registry<'s>,
    ) {
        let entry = self.entry;
        let Some((active, lease)) = state::Active::select(self) else {
            return;
        };
        if active.request.deadline > now {
            return;
        }
        match lease.take() {
            Some(lease) => reg.ids.release(lease),
            None => {
                entry.clear(ledger::Pending::id(active.request.stream()));
            }
        }
        active.retry(retry, hard, now, &mut reg.live, error::Kind::Timeout);
    }
}
