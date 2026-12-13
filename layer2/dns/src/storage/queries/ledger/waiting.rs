use std::time;

use o3::mem::slot;

use crate::{
    lookup::error,
    query::answer::reply,
    storage::queries::{state, state::Branch, tx},
    wire::response,
};

pub(in crate::storage::queries) struct Waiting<'a, 's> {
    pub(super) active: state::Active<'a, 's>,
    pub(super) phase: slot::Occupied<'a, tx::Lease<'s>, (), slot::Tagged>,
    pub(super) ids: &'a mut tx::Table<'s>,
    pub(super) hard: time::Instant,
}

impl<'a, 's> Waiting<'a, 's> {
    pub(in crate::storage::queries) fn request(&self) -> &state::Request<'s> {
        self.active.request
    }

    pub(in crate::storage::queries) fn transaction(&self) -> &tx::Lease<'s> {
        self.phase.get()
    }

    fn release(self) -> (state::Active<'a, 's>, &'a mut tx::Table<'s>) {
        self.ids.release(self.phase.take().0);
        (self.active, self.ids)
    }

    pub(in crate::storage::queries) fn apply<F, const N: usize>(
        self,
        reply: reply::Reply<'_, F, N>,
        retry: state::Retry,
        now: time::Instant,
    ) -> Branch<(), F, N> {
        let hard = self.hard;
        self.release().0.apply(reply, retry, hard, now)
    }

    pub(in crate::storage::queries) fn failed<F, const N: usize>(
        self,
        retry: state::Retry,
        now: time::Instant,
        cause: error::Kind,
    ) -> Branch<(), F, N> {
        let hard = self.hard;
        self.release().0.failed(retry, hard, now, cause)
    }

    pub(super) fn rollback<F, const N: usize>(self) -> Branch<(), F, N> {
        self.release();
        Branch::Active(())
    }

    pub(in crate::storage::queries) fn udp<F, const N: usize>(
        self,
        data: response::Datagram<'_, F, N>,
        cookie: tx::Cookie,
        server: crate::ServerIndex,
        retry: state::Retry,
        now: time::Instant,
    ) -> Branch<(), F, N> {
        let hard = self.hard;
        let (active, ids) = self.release();
        match data {
            response::Datagram::Authenticated {
                reply,
                server_cookie: value,
            } => {
                let _ = ids.cookies.cache(cookie, server, value);
                active.apply(reply, retry, hard, now)
            }
            response::Datagram::BadCookie {
                server_cookie: value,
            } => {
                if ids.cookies.cache(cookie, server, value).is_continue() {
                    active.cookie()
                } else {
                    active.fallback()
                }
            }
            response::Datagram::StreamRequired => active.fallback(),
        }
    }
}
