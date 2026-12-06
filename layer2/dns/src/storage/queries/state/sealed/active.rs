use std::{convert::Infallible, ops, ptr, time};

use crate::{
    lookup::error,
    query::answer::reply,
    storage::queries::{ledger, state, stream, tx},
};

pub(in crate::storage::queries) struct Active<'a, 's, const N: usize, P = ()> {
    row: *mut state::Row<'s, N>,
    pub(in crate::storage::queries) request: &'a mut state::Request<'s>,
    phase: P,
}

impl<'a, 's, const N: usize> Active<'a, 's, N> {
    pub(super) fn select(
        owner: &'a mut state::Row<'s, N>,
    ) -> Option<(Self, &'a mut Option<tx::Lease<'s>>)> {
        let row = ptr::from_mut(&mut *owner);
        let state::Branch::Active(request) = &mut owner.value else {
            return None;
        };
        Some((
            Self {
                row,
                request,
                phase: (),
            },
            &mut owner.transaction,
        ))
    }

    pub(in crate::storage::queries) fn pending(owner: &'a mut state::Row<'s, N>) -> Option<Self> {
        let (active, lease) = Self::select(owner)?;
        lease.is_none().then_some(active)
    }
}

impl<'a, 's, const N: usize> Active<'a, 's, N, &'a mut tx::Lease<'s>> {
    pub(in crate::storage::queries) fn waiting(owner: &'a mut state::Row<'s, N>) -> Option<Self> {
        let (Active { row, request, .. }, lease) = Active::select(owner)?;
        Some(Self {
            row,
            request,
            phase: lease.as_mut()?,
        })
    }

    pub(in crate::storage::queries) fn transaction(&self) -> &tx::Lease<'s> {
        self.phase
    }

    pub(in crate::storage::queries) fn release(self, ids: &mut tx::Table<'s>) -> Active<'a, 's, N> {
        let Self {
            row,
            request,
            phase,
        } = self;
        // SAFETY: waiting borrowed this exact Some payload and its disjoint
        // active request. Move only the lease and clear its owner before release.
        let lease = unsafe {
            let lease = ptr::read(phase);
            ptr::write(&raw mut (*row).transaction, None);
            lease
        };
        ids.release(lease);
        Active {
            row,
            request,
            phase: (),
        }
    }
}

impl<'s, const N: usize> Active<'_, 's, N> {
    pub(in crate::storage::queries) fn bind(self, lease: tx::Lease<'s>) {
        // SAFETY: pending retained this row with no installed transaction;
        // the borrowed request and transaction occupy disjoint fields.
        unsafe { (*self.row).transaction = Some(lease) };
    }

    pub(in crate::storage::queries) fn requeue(self) {
        let id = ledger::Pending::id(self.request.stream());
        // SAFETY: entry is disjoint from the request in this exclusively held row.
        unsafe { (*self.row).entry.set(id) };
    }

    pub(in crate::storage::queries) fn finish(
        self,
        live: &mut stream::Live,
        next: state::Branch<Infallible, N>,
    ) {
        self.request.release(live);
        // SAFETY: the request borrow has ended and the separate transaction is absent.
        // Replacing the branch drops its old request in place after stream release.
        unsafe {
            (*self.row).value = match next {
                state::Branch::Active(never) => match never {},
                state::Branch::Done {
                    addresses: addrs,
                    valid_until: until,
                } => state::Branch::Done {
                    addresses: addrs,
                    valid_until: until,
                },
                state::Branch::Empty => state::Branch::Empty,
                state::Branch::Failed(cause) => state::Branch::Failed(cause),
            };
        }
    }
}

impl<'s, const N: usize> Active<'_, 's, N> {
    pub(in crate::storage::queries) fn apply(
        self,
        reply: reply::Reply<'_, N>,
        retry: state::Retry,
        hard: time::Instant,
        now: time::Instant,
        live: &mut stream::Live,
    ) {
        match reply {
            reply::Reply::Addresses {
                values,
                ttl,
                alias_hops: hops,
            } => {
                if let Err(cause) = self.request.hops(hops) {
                    return self.finish(live, state::Branch::Failed(error::Kind::Malformed(cause)));
                }
                let until = match self.request.try_expiry(now, ttl) {
                    Ok(until) => until,
                    Err(cause) => {
                        return self
                            .finish(live, state::Branch::Failed(error::Kind::Timing(cause)));
                    }
                };
                let next = state::Branch::Done {
                    addresses: values,
                    valid_until: until,
                };
                self.finish(live, next)
            }
            reply::Reply::Alias { name, ttl, hops } => {
                let name = match crate::host::Name::try_decode(name) {
                    Ok(name) => name,
                    Err(cause) => {
                        return self.finish(
                            live,
                            state::Branch::Failed(error::Kind::Malformed(error::Malformed::Name(
                                cause,
                            ))),
                        );
                    }
                };
                let until = match self.request.try_expiry(now, ttl) {
                    Ok(until) => until,
                    Err(cause) => {
                        return self
                            .finish(live, state::Branch::Failed(error::Kind::Timing(cause)));
                    }
                };
                if let Err(cause) = self.request.try_alias(name, until, hops) {
                    return self.finish(live, state::Branch::Failed(error::Kind::Malformed(cause)));
                }
                self.request.deadline = retry.deadline(now, hard);
                self.requeue()
            }
            reply::Reply::NoData => self.finish(live, state::Branch::Empty),
            reply::Reply::Truncated => self.stream(live),
            reply::Reply::NameError => self.finish(live, state::Branch::Failed(error::Kind::Name)),
            reply::Reply::Refused => self.retry(retry, hard, now, live, error::Kind::Refused),
            reply::Reply::Server { code } => {
                self.retry(retry, hard, now, live, error::Kind::Server { code })
            }
            reply::Reply::Capacity { actual } => self.finish(
                live,
                state::Branch::Failed(error::Kind::Capacity { limit: N, actual }),
            ),
            reply::Reply::Malformed(cause) => {
                self.finish(live, state::Branch::Failed(error::Kind::Malformed(cause)))
            }
        }
    }

    /// Retry one authenticated challenge with the latest accepted cookie pair,
    /// preserving the attempt's original deadline.
    pub(in crate::storage::queries) fn cookie(self, live: &mut stream::Live) {
        match self.request.retry_cookie() {
            ops::ControlFlow::Continue(()) => self.requeue(),
            ops::ControlFlow::Break(()) => self.stream(live),
        }
    }

    pub(in crate::storage::queries) fn stream(self, live: &mut stream::Live) {
        match self.request.start_stream(live) {
            ops::ControlFlow::Continue(()) => self.requeue(),
            ops::ControlFlow::Break(()) => {
                self.finish(live, state::Branch::Failed(error::Kind::Truncated))
            }
        }
    }

    pub(in crate::storage::queries) fn retry(
        self,
        retry: state::Retry,
        hard: time::Instant,
        now: time::Instant,
        live: &mut stream::Live,
        error: error::Kind,
    ) {
        if error.is_terminal() {
            return self.finish(live, state::Branch::Failed(error));
        }
        if hard <= now {
            return self.finish(live, state::Branch::Failed(error::Kind::Timeout));
        }
        if let Some(attempt) = self.request.attempt().next(retry.attempts) {
            self.request.retry(attempt, live);
            self.request.deadline = retry.deadline(now, hard);
            return self.requeue();
        }
        self.finish(live, state::Branch::Failed(error))
    }
}
