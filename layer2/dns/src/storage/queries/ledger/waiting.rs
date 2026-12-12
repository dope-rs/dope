use std::time;

use crate::{
    lookup::error,
    query::answer::reply,
    storage::queries::{index, ledger, state, tx},
    wire::response,
};

/// Borrows the exact waiting fields until rejection or one consuming transition.
pub(in crate::storage::queries) struct Waiting<'ledger, 's, F, const N: usize> {
    active: state::Active<'ledger, 's, F, N, &'ledger mut tx::Lease<'s>>,
    reg: &'ledger mut ledger::Registry<'s>,
    hard: time::Instant,
}

impl<'ledger, 's, F, const N: usize> Waiting<'ledger, 's, F, N> {
    pub(in crate::storage::queries::ledger) fn try_new(
        slot: &'ledger mut state::Row<'s, F, N>,
        reg: &'ledger mut ledger::Registry<'s>,
        hard: time::Instant,
        filter: ledger::Filter,
    ) -> Option<Self> {
        let active = state::Active::waiting(slot)?;
        filter
            .matches(active.request, active.transaction())
            .then_some(Self { active, reg, hard })
    }

    pub(in crate::storage::queries) fn request(&self) -> &state::Request<'s> {
        self.active.request
    }

    pub(in crate::storage::queries) fn transaction(&self) -> &tx::Lease<'s> {
        self.active.transaction()
    }

    pub(in crate::storage::queries) fn deadline(&self) -> time::Instant {
        self.active.request.deadline
    }

    pub(in crate::storage::queries) fn apply(
        self,
        reply: reply::Reply<'_, F, N>,
        retry: state::Retry,
        now: time::Instant,
    ) {
        let hard = self.hard;
        let reg = self.reg;
        let active = self.active.release(&mut reg.ids);
        active.apply(reply, retry, hard, now, &mut reg.live);
    }

    pub(in crate::storage::queries) fn failed(
        self,
        retry: state::Retry,
        now: time::Instant,
        cause: error::Kind,
    ) {
        let hard = self.hard;
        let reg = self.reg;
        let active = self.active.release(&mut reg.ids);
        active.retry(retry, hard, now, &mut reg.live, cause);
    }

    pub(in crate::storage::queries) fn rollback(self) {
        self.active.release(&mut self.reg.ids).requeue();
    }

    pub(in crate::storage::queries) fn udp(
        self,
        data: response::Datagram<'_, F, N>,
        cookie: tx::Cookie,
        server: index::Server,
        retry: state::Retry,
        now: time::Instant,
    ) {
        let hard = self.hard;
        let reg = self.reg;
        let active = self.active.release(&mut reg.ids);
        match data {
            response::Datagram::Authenticated {
                reply,
                server_cookie: value,
            } => {
                let _ = reg.ids.cookies.cache(cookie, server, value);
                active.apply(reply, retry, hard, now, &mut reg.live);
            }
            response::Datagram::BadCookie {
                server_cookie: value,
            } => {
                if reg.ids.cookies.cache(cookie, server, value).is_continue() {
                    active.cookie(&mut reg.live);
                } else {
                    active.stream(&mut reg.live);
                }
            }
            response::Datagram::StreamRequired => active.stream(&mut reg.live),
        }
    }
}
