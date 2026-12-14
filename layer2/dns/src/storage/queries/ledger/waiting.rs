use std::{net, time};

use o3::mem;

use crate::{
    lookup::error,
    storage::queries::{Retirement, state, state::Branch, tx},
    wire::{Id, packet::Packet, response},
};

pub(in crate::storage::queries) struct Waiting<'a, 's> {
    pub(in crate::storage::queries) active: state::Active<'a, 's>,
    pub(in crate::storage::queries) phase: &'a mut mem::raw::Storage<tx::Lease<'s>>,
    pub(in crate::storage::queries) ids: &'a mut tx::Table<'s>,
    pub(in crate::storage::queries) hard: time::Instant,
}

pub(in crate::storage::queries) trait Action {
    fn apply<F: state::Select, const N: usize>(
        self,
        wait: Waiting<'_, '_>,
    ) -> Option<Branch<(), F, N>>;
}

pub(in crate::storage::queries) struct Timed<A> {
    pub(super) event: A,
    pub(super) retry: state::Retry,
    pub(super) now: time::Instant,
}

pub(in crate::storage::queries) struct Undo(pub(in crate::storage::queries) Id);

impl Action for Undo {
    fn apply<F: state::Select, const N: usize>(
        self,
        wait: Waiting<'_, '_>,
    ) -> Option<Branch<(), F, N>> {
        let phase = wait.phase.occupied()?;
        let tx::Lease::Tcp(lease) = phase.get() else {
            return None;
        };
        if lease.id() != self.0 {
            return None;
        }
        wait.ids.release(phase.take().0);
        Some(Branch::Active(()))
    }
}

pub(in crate::storage::queries) struct Failure {
    pub(in crate::storage::queries) id: Id,
    pub(in crate::storage::queries) epoch: tx::Epoch,
    pub(in crate::storage::queries) server: net::SocketAddr,
    pub(in crate::storage::queries) cause: error::Kind,
}

impl Action for Timed<Failure> {
    fn apply<F: state::Select, const N: usize>(
        self,
        wait: Waiting<'_, '_>,
    ) -> Option<Branch<(), F, N>> {
        let phase = wait.phase.occupied()?;
        let tx::Lease::Udp(lease) = phase.get() else {
            return None;
        };
        let req = &wait.active.request;
        if lease.id() != self.event.id
            || lease.epoch() != self.event.epoch
            || req.stream().is_some()
            || req.address() != self.event.server
        {
            return None;
        }
        wait.ids.release(phase.take().0);
        Some(
            wait.active
                .failed(self.retry, wait.hard, self.now, self.event.cause),
        )
    }
}

pub(in crate::storage::queries) struct Retire {
    pub(in crate::storage::queries) server: crate::ServerIndex,
    pub(in crate::storage::queries) end: Retirement,
}

impl Action for Timed<Retire> {
    fn apply<F: state::Select, const N: usize>(
        self,
        wait: Waiting<'_, '_>,
    ) -> Option<Branch<(), F, N>> {
        let phase = wait.phase.occupied()?;
        if wait.active.request.stream() != Some(self.event.server) {
            return None;
        }
        let hard = wait.hard;
        wait.ids.release(phase.take().0);
        let active = wait.active;
        Some(match self.event.end {
            Retirement::Expired if active.request.deadline <= self.now => {
                active.failed(self.retry, hard, self.now, error::Kind::Timeout)
            }
            Retirement::Resume | Retirement::Expired => Branch::Active(()),
            Retirement::Fail(error) => active.failed(self.retry, hard, self.now, error),
        })
    }
}

pub(in crate::storage::queries) struct Reply<'a, S> {
    pub(in crate::storage::queries) id: Id,
    pub(in crate::storage::queries) server: S,
    pub(in crate::storage::queries) msg: Packet<'a>,
}

impl Action for Timed<Reply<'_, net::SocketAddr>> {
    fn apply<F: state::Select, const N: usize>(
        self,
        wait: Waiting<'_, '_>,
    ) -> Option<Branch<(), F, N>> {
        let phase = wait.phase.occupied()?;
        let tx::Lease::Udp(lease) = phase.get() else {
            return None;
        };
        let req = &wait.active.request;
        if lease.id() != self.event.id
            || self.now >= req.deadline
            || req.stream().is_some()
            || self.event.server != req.address()
        {
            return None;
        }
        let cookie = lease.cookie();
        let data = response::udp::<F, N>(self.event.msg, req.name(), cookie.client()).ok()?;
        let server = req.server();
        wait.ids.release(phase.take().0);
        let active = wait.active;
        Some(match data {
            response::Datagram::Authenticated {
                reply,
                server_cookie: value,
            } => {
                let _ = wait.ids.cookies.cache(cookie, server, value);
                active.apply(reply, self.retry, wait.hard, self.now)
            }
            response::Datagram::BadCookie {
                server_cookie: value,
            } => {
                if wait.ids.cookies.cache(cookie, server, value).is_continue() {
                    active.cookie()
                } else {
                    active.fallback()
                }
            }
            response::Datagram::StreamRequired => active.fallback(),
        })
    }
}

impl Action for Timed<Reply<'_, crate::ServerIndex>> {
    fn apply<F: state::Select, const N: usize>(
        self,
        wait: Waiting<'_, '_>,
    ) -> Option<Branch<(), F, N>> {
        let phase = wait.phase.occupied()?;
        let tx::Lease::Tcp(lease) = phase.get() else {
            return None;
        };
        let req = &wait.active.request;
        if lease.id() != self.event.id
            || self.now >= req.deadline
            || req.stream() != Some(self.event.server)
        {
            return None;
        }
        let reply = response::decode::<F, N>(self.event.msg, req.name());
        wait.ids.release(phase.take().0);
        Some(match reply {
            Ok(reply) => wait.active.apply(reply, self.retry, wait.hard, self.now),
            Err(error) => wait.active.failed(
                self.retry,
                wait.hard,
                self.now,
                error::Kind::Malformed(error),
            ),
        })
    }
}
