use dope::core::driver::{receive::credit, route};
use std::{cell, convert, marker, num, sync::Arc};

use dope::manifold::network::wire;
use o3::{base::marker::ThreadBound, buffer::pool, depot::capacity, mem::quota};
use wire::{domain, open, receive::reserve::Resource};

use crate::error;
use crate::state::buffers;
use crate::tls::receive::waiters;
use crate::tls::{self, client, output, roles};

pub mod layout;

/// Worker-owned connection admission and reusable transport buffers.
pub struct Sessions<
    R: roles::Protocol = rustls::ServerConnection,
    ID: route::Identity = route::KeyTag<0>,
> {
    pub(super) capacity: capacity::Count,
    pub(super) buffers: cell::OnceCell<Pools>,
    role: marker::PhantomData<fn() -> (R, ID)>,
    _bound: ThreadBound,
}

impl<R: roles::Protocol, ID: route::Identity> Sessions<R, ID> {
    /// Records exact connection capacity; binding allocates transport storage.
    pub fn try_new(cap: usize) -> Result<Self, capacity::Error> {
        Ok(Self::from_count(capacity::Count::try_from(cap)?))
    }

    pub(super) fn from_count(capacity: capacity::Count) -> Self {
        Self {
            capacity,
            buffers: cell::OnceCell::new(),
            role: marker::PhantomData,
            _bound: ThreadBound::NEW,
        }
    }
}

pub struct Bound<
    'd,
    R: roles::Protocol = rustls::ServerConnection,
    ID: route::Identity = route::KeyTag<0>,
> {
    pub(super) plan: layout::Plan,
    pub(super) role: R::Config,
    pub(super) storage: &'d Sessions<R, ID>,
}

pub struct Config<R: roles::Protocol = rustls::ServerConnection> {
    pub(super) role: R::Config,
    plan: layout::Plan,
    _bound: ThreadBound,
}

impl<R: roles::Protocol> Config<R> {
    #[doc(hidden)]
    pub fn bind<'d, ID: route::Identity>(self, store: &'d Sessions<R, ID>) -> Bound<'d, R, ID> {
        let Self { role, plan, .. } = self;
        Bound {
            plan,
            role,
            storage: store,
        }
    }

    /// Sets receive-pool capacity to `max` staged records plus one assembly slot.
    /// Receive waits while all slots are retained. By default all slots are
    /// allocated when the endpoint is bound.
    pub fn with_staged(mut self, max: layout::Staged) -> Self {
        self.plan = self.plan.with_staged(max);
        self
    }

    /// Bounds transport buffers that may concurrently retain outbound ciphertext.
    pub fn with_send(mut self, max: num::NonZero<usize>) -> Self {
        self.plan = self.plan.with_send(max);
        self
    }

    /// Allocates `warm` receive slots at binding, rejecting values above the limit.
    /// Later growth preserves the limit and returns exact allocation errors.
    /// Without this option, binding preallocates the entire receive pool.
    pub fn with_growth(mut self, warm: num::NonZero<u32>) -> Self {
        self.plan = self.plan.with_growth(warm);
        self
    }

    pub const fn plan(&self) -> layout::Plan {
        self.plan
    }
}

impl<R: roles::Protocol, ID: route::Identity> domain::Plan<tls::Tls<R>, ID> for Config<R> {
    type Error = convert::Infallible;

    fn bind<'d>(self, store: &'d Sessions<R, ID>) -> Result<Bound<'d, R, ID>, Self::Error>
    where
        tls::Tls<R>: 'd,
        ID: 'd,
    {
        Ok(Config::bind(self, store))
    }
}

impl<T: Into<client::Plan>> From<T> for Config<rustls::ClientConnection> {
    fn from(target: T) -> Self {
        Self {
            role: target.into(),
            plan: layout::Plan::new(),
            _bound: ThreadBound::NEW,
        }
    }
}

impl From<Arc<rustls::ServerConfig>> for Config<rustls::ServerConnection> {
    fn from(role: Arc<rustls::ServerConfig>) -> Self {
        Self {
            role,
            plan: layout::Plan::new(),
            _bound: ThreadBound::NEW,
        }
    }
}

pub(super) struct Pools {
    pub(super) sessions: quota::Ledger,
    pub(super) recv: buffers::Receive,
    pub(super) send: pool::Pool,
}

pub struct Runtime<'w, 'd, R: roles::Protocol + 'w, ID: route::Identity + 'w>
where
    'd: 'w,
{
    pub(super) pending: Option<(tls::Connection<'w, R, ID>, output::Storage<'w>)>,
    pub(super) buffers: &'w Pools,
    pub(super) waiters: waiters::Queue<'d, ID>,
    pub(super) role: R::Config,
}

impl<ID: route::Identity> domain::Reconfigure for Runtime<'_, '_, rustls::ServerConnection, ID> {
    type Config = Arc<rustls::ServerConfig>;

    /// Replaces future server policy and discards the cached opening.
    /// Admitted connections retain their policy.
    fn reconfigure(&mut self, config: Self::Config) {
        self.pending = None;
        self.role = config;
    }
}

impl<R: roles::Protocol, ID: route::Identity> Runtime<'_, '_, R, ID> {
    fn ready(&self) -> Option<Resource> {
        let resource = if self.waiters.has_waiters(Resource::Recv) {
            Resource::Recv
        } else if self.waiters.has_waiters(Resource::Send) && self.buffers.send.available() != 0 {
            Resource::Send
        } else {
            return None;
        };
        match &self.buffers.recv {
            buffers::Receive::Fixed(pool) => pool.available() != 0,
            buffers::Receive::Growing(pool) => !pool.is_full(),
        }
        .then_some(resource)
    }
}

impl<'w, 'd, R: roles::Protocol + 'w, ID: route::Identity + 'w>
    open::Runtime<'w, 'd, tls::Tls<R>, ID> for Runtime<'w, 'd, R, ID>
where
    'd: 'w,
{
    fn is_ready(&self) -> bool {
        self.ready().is_some()
    }

    fn take_ready(&mut self) -> Option<credit::Held<'d, ID>> {
        self.waiters.take(self.ready()?)
    }

    fn try_open(
        &mut self,
    ) -> Result<
        Option<(tls::Connection<'w, R, ID>, output::Storage<'w>)>,
        open::Error<'w, tls::Tls<R>>,
    > {
        if let Some(parts) = self.pending.take() {
            return Ok(Some(parts));
        }
        let Some(lease) = self.buffers.sessions.open() else {
            return Ok(None);
        };
        let pending = if R::SEND_ON_OPEN {
            let Some(cursor) = self.buffers.send.view() else {
                return Ok(None);
            };
            Some(cursor)
        } else {
            None
        };
        let opened = R::open(&self.role, roles::Contract(())).and_then(|conn| {
            tls::Connection::new(
                conn,
                self.buffers,
                lease,
                output::Storage { buffer: pending },
            )
        });
        match opened {
            Ok(parts) => Ok(Some(parts)),
            Err(error::Error::BufferUnavailable) => Ok(None),
            Err(cause) => Err(open::Error::from_cause(cause)),
        }
    }

    fn retry(&mut self, wire: tls::Connection<'w, R, ID>, send: output::Storage<'w>) {
        self.pending = Some((wire, send));
    }
}
