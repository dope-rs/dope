use std::{ops, time};

use crate::{
    lookup::error,
    query::answer::reply,
    storage::queries::{
        state::{Branch, Request, Retry},
        stream,
    },
};

pub(in crate::storage::queries) struct Active<'a, 's> {
    pub(in crate::storage::queries) request: &'a mut Request<'s>,
    pub(in crate::storage::queries) live: &'a mut stream::Live,
}

impl Active<'_, '_> {
    pub(in crate::storage::queries) fn apply<F, const N: usize>(
        self,
        reply: reply::Reply<'_, F, N>,
        retry: Retry,
        hard: time::Instant,
        now: time::Instant,
    ) -> Branch<(), F, N> {
        match reply {
            reply::Reply::Addresses {
                values,
                ttl,
                alias_hops: hops,
            } => {
                if let Err(cause) = self.request.hops(hops) {
                    return Branch::Failed(error::Kind::Malformed(cause));
                }
                match self.request.try_expiry(now, ttl) {
                    Ok(until) => Branch::Done(values, until),
                    Err(cause) => Branch::Failed(error::Kind::Timing(cause)),
                }
            }
            reply::Reply::Alias { name, ttl, hops } => {
                let name = match crate::host::Name::try_decode(name) {
                    Ok(name) => name,
                    Err(cause) => {
                        return Branch::Failed(error::Kind::Malformed(error::Malformed::Name(
                            cause,
                        )));
                    }
                };
                let until = match self.request.try_expiry(now, ttl) {
                    Ok(until) => until,
                    Err(cause) => return Branch::Failed(error::Kind::Timing(cause)),
                };
                if let Err(cause) = self.request.try_alias(name, until, hops) {
                    return Branch::Failed(error::Kind::Malformed(cause));
                }
                self.request.deadline = retry.deadline(now, hard);
                Branch::Active(())
            }
            reply::Reply::NoData => Branch::Empty,
            reply::Reply::Truncated => self.fallback(),
            reply::Reply::NameError => Branch::Failed(error::Kind::Name),
            reply::Reply::Refused => self.failed(retry, hard, now, error::Kind::Refused),
            reply::Reply::Server { code } => {
                self.failed(retry, hard, now, error::Kind::Server { code })
            }
            reply::Reply::Capacity { actual } => {
                Branch::Failed(error::Kind::Capacity { limit: N, actual })
            }
            reply::Reply::Malformed(cause) => Branch::Failed(error::Kind::Malformed(cause)),
        }
    }

    pub(in crate::storage::queries) fn cookie<F, const N: usize>(self) -> Branch<(), F, N> {
        match self.request.retry_cookie() {
            ops::ControlFlow::Continue(()) => Branch::Active(()),
            ops::ControlFlow::Break(()) => self.fallback(),
        }
    }

    pub(in crate::storage::queries) fn fallback<F, const N: usize>(self) -> Branch<(), F, N> {
        match self.request.start_stream(self.live) {
            ops::ControlFlow::Continue(()) => Branch::Active(()),
            ops::ControlFlow::Break(()) => Branch::Failed(error::Kind::Truncated),
        }
    }

    pub(in crate::storage::queries) fn failed<F, const N: usize>(
        self,
        retry: Retry,
        hard: time::Instant,
        now: time::Instant,
        error: error::Kind,
    ) -> Branch<(), F, N> {
        if error.is_terminal() {
            return Branch::Failed(error);
        }
        if hard <= now {
            return Branch::Failed(error::Kind::Timeout);
        }
        if let Some(attempt) = self.request.attempt().next(retry.attempts) {
            self.request.retry(attempt, self.live);
            self.request.deadline = retry.deadline(now, hard);
            return Branch::Active(());
        }
        Branch::Failed(error)
    }
}
