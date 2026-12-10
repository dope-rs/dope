use std::time::Instant;

use dope::core::driver::schedule::clock;
use o3::base::time::{Nanos, Unix};

use crate::{
    config, host,
    lookup::{self, error},
    query::family,
    storage::queries::{Entry, state},
};

pub(in crate::storage::queries) struct Query<'s, const N: usize> {
    pub(in crate::storage::queries) reason: lookup::Reason,
    pub(in crate::storage::queries) started_unix_ns: Unix<Nanos>,
    pub(in crate::storage::queries) started_at: Instant,
    pub(in crate::storage::queries) hard_deadline: Instant,
    branches: [state::Row<'s, N>; family::Version::COUNT],
}

impl<'s, const N: usize> Query<'s, N> {
    /// Uses the deadline admitted from this observation and configuration.
    pub(in crate::storage::queries) fn new<'d>(
        reason: lookup::Reason,
        unix: Unix<Nanos>,
        start: clock::Moment<'d>,
        hard: clock::Deadline<'d>,
        name: &host::Name,
        config: &'s config::Validated,
        entries: [Entry<'s>; 2],
    ) -> Self {
        let hard = hard.into_raw();
        let end = state::Retry::from_config(config).deadline(start.into_raw(), hard);
        let server = config.servers.first();
        let [four, six] = entries;
        Self {
            reason,
            started_unix_ns: unix,
            started_at: start.into_raw(),
            hard_deadline: hard,
            branches: [
                state::Row::new(four, state::Request::new(name.clone(), end, server)),
                state::Row::new(six, state::Request::new(name.clone(), end, server)),
            ],
        }
    }

    pub(in crate::storage::queries) fn entries(&self) -> [Entry<'s>; 2] {
        self.branches.each_ref().map(state::Row::entry)
    }

    pub(in crate::storage::queries) const fn branch_mut(
        &mut self,
        family: family::Version,
    ) -> &mut state::Row<'s, N> {
        &mut self.branches[family.index()]
    }

    pub(in crate::storage::queries) fn complete(
        &self,
        now: Instant,
    ) -> Option<Result<state::Answer<N>, error::Kind>> {
        use state::Branch::{Active, Done, Empty, Failed};

        let [four, six] = &self.branches;
        let (head, tail, until) = match (&four.value, &six.value) {
            (Active(_), _) | (_, Active(_)) => return None,
            (Failed(a), Failed(b)) if b.is_terminal() && !a.is_terminal() => return Some(Err(*b)),
            (Failed(kind), _) | (_, Failed(kind)) => return Some(Err(*kind)),
            (Empty, Empty) => return Some(Err(error::Kind::Empty)),
            (Done(addrs, until), Empty) | (Empty, Done(addrs, until)) => (addrs, None, *until),
            (Done(addrs, first), Done(tail, last)) => (addrs, Some(tail), (*first).min(*last)),
        };
        Some(
            head.try_concat(tail)
                .map(|addrs| state::Answer {
                    addresses: addrs,
                    started_at: self.started_at,
                    completed_at: now,
                    valid_until: until,
                })
                .map_err(|err| error::Kind::Capacity {
                    limit: err.capacity,
                    actual: N + 1,
                }),
        )
    }

    pub(in crate::storage::queries) fn deadline(&self) -> Option<Instant> {
        self.branches
            .iter()
            .filter_map(|row| row.value.deadline())
            .min()
    }

    pub(in crate::storage::queries) fn has_stream(&self) -> bool {
        self.branches.iter().any(|row| row.value.is_stream())
    }
}
