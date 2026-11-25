use std::{ptr, time};

use crate::{
    lookup::error,
    query::answer::reply,
    storage::queries::{index, ledger, state, tx},
    wire::response,
};

/// Borrows the exact waiting fields until rejection or one consuming transition.
pub(in crate::storage::queries) struct State<'ledger, 's, const N: usize> {
    slot: *mut state::Row<'s, N>,
    probe: &'ledger mut state::Attempt<'s>,
    transaction: &'ledger mut tx::Lease<'s>,
    reg: &'ledger mut ledger::Registry<'s>,
    hard: time::Instant,
}

struct Active<'ledger, 's, const N: usize> {
    slot: &'ledger mut state::Row<'s, N>,
    reg: &'ledger mut ledger::Registry<'s>,
    probe: state::Attempt<'s>,
}

impl<'ledger, 's, const N: usize> State<'ledger, 's, N> {
    pub(in crate::storage::queries::ledger) fn try_new(
        slot: &'ledger mut state::Row<'s, N>,
        reg: &'ledger mut ledger::Registry<'s>,
        hard: time::Instant,
        filter: ledger::Filter,
    ) -> Option<Self> {
        let owner = ptr::from_mut(slot);
        let state::Branch::Waiting {
            attempt: probe,
            transaction,
        } = &mut slot.value
        else {
            return None;
        };
        if !filter.matches(probe, transaction) {
            return None;
        }
        Some(Self {
            slot: owner,
            probe,
            transaction,
            reg,
            hard,
        })
    }

    pub(in crate::storage::queries) fn request(&self) -> &state::Request<'s> {
        self.probe.request()
    }

    pub(in crate::storage::queries) fn transaction(&self) -> &tx::Lease<'s> {
        self.transaction
    }

    pub(in crate::storage::queries) fn deadline(&self) -> time::Instant {
        self.probe.deadline()
    }

    pub(in crate::storage::queries) fn apply(
        self,
        reply: reply::Reply<'_, N>,
        retry: state::Retry,
        now: time::Instant,
    ) {
        let hard = self.hard;
        let Active { slot, reg, probe } = self.take();
        probe.apply(reply, retry, hard, now, &mut reg.live, slot);
    }

    pub(in crate::storage::queries) fn failed(
        self,
        retry: state::Retry,
        now: time::Instant,
        cause: error::Kind,
    ) {
        let hard = self.hard;
        let Active { slot, reg, probe } = self.take();
        probe.retry(retry, hard, now, &mut reg.live, cause, slot);
    }

    pub(in crate::storage::queries) fn rollback(self) {
        let Active { slot, probe, .. } = self.take();
        slot.pending(probe);
    }

    pub(in crate::storage::queries) fn udp(
        self,
        data: response::Datagram<'_, N>,
        cookie: tx::Cookie,
        server: index::Server,
        retry: state::Retry,
        now: time::Instant,
    ) {
        let hard = self.hard;
        let Active { slot, reg, probe } = self.take();
        match data {
            response::Datagram::Authenticated { reply, server_cookie } => {
                reg.ids.cache(cookie, server, server_cookie);
                probe.apply(reply, retry, hard, now, &mut reg.live, slot);
            }
            response::Datagram::BadCookie { server_cookie } => {
                if reg.ids.cache(cookie, server, server_cookie) {
                    probe.cookie(&mut reg.live, slot);
                } else {
                    probe.stream(&mut reg.live, slot);
                }
            }
            response::Datagram::StreamRequired => probe.stream(&mut reg.live, slot),
        }
    }

    fn take(self) -> Active<'ledger, 's, N> {
        let Self { slot, probe, transaction, reg, .. } = self;
        // SAFETY: the private constructor retains the exact two Waiting fields
        // and their exclusive Row loan. Move both once, end those field loans,
        // and overwrite the parent before any user code or release can run.
        let (slot, probe, transaction) = unsafe {
            let probe = ptr::read(probe);
            let transaction = ptr::read(transaction);
            ptr::write(&raw mut (*slot).value, state::Branch::Empty);
            (&mut *slot, probe, transaction)
        };
        reg.ids.release(transaction);
        Active { slot, reg, probe }
    }
}
