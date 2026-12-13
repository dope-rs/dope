use std::{net, time::Instant};

use dope::{core::driver::schedule::clock, manifold::service::address::Set};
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
    pub(in crate::storage::queries) four: state::Row<'s, net::Ipv4Addr, N>,
    pub(in crate::storage::queries) six: state::Row<'s, net::Ipv6Addr, N>,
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
            four: state::Row::new(four, state::Request::new(name.clone(), end, server)),
            six: state::Row::new(six, state::Request::new(name.clone(), end, server)),
        }
    }

    pub(in crate::storage::queries) fn entries(&self) -> [Entry<'s>; 2] {
        [self.four.entry(), self.six.entry()]
    }

    pub(in crate::storage::queries) fn complete(
        &self,
        now: Instant,
    ) -> Option<Result<error::Completion<N>, error::Kind>> {
        use state::Branch::{Active, Done, Empty, Failed};

        let (four, six, until) = match (&self.four.value, &self.six.value) {
            (Active(_), _) | (_, Active(_)) => return None,
            (Failed(a), Failed(b)) if b.is_terminal() && !a.is_terminal() => return Some(Err(*b)),
            (Failed(kind), _) | (_, Failed(kind)) => return Some(Err(*kind)),
            (Empty, Empty) => return Some(Err(error::Kind::Empty)),
            (Done(four, until), Empty) => (Some(four), None, *until),
            (Empty, Done(six, until)) => (None, Some(six), *until),
            (Done(four, first), Done(six, last)) => (Some(four), Some(six), (*first).min(*last)),
        };
        Some(
            Set::try_join(four, six)
                .map(|addrs| error::Completion {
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
        [self.four.value.deadline(), self.six.value.deadline()]
            .into_iter()
            .flatten()
            .min()
    }

    pub(in crate::storage::queries) fn has_stream(&self) -> bool {
        self.four.value.is_stream() || self.six.value.is_stream()
    }
}

pub(in crate::storage::queries) trait Select: family::Address {
    fn row<'q, 's, const N: usize>(query: &'q mut Query<'s, N>) -> &'q mut state::Row<'s, Self, N>;
}

impl Select for net::Ipv4Addr {
    fn row<'q, 's, const N: usize>(query: &'q mut Query<'s, N>) -> &'q mut state::Row<'s, Self, N> {
        &mut query.four
    }
}

impl Select for net::Ipv6Addr {
    fn row<'q, 's, const N: usize>(query: &'q mut Query<'s, N>) -> &'q mut state::Row<'s, Self, N> {
        &mut query.six
    }
}
