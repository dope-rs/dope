use dope::core::driver::{route, schedule::maint};
use std::{cell, convert, marker, num, ops::ControlFlow, sync::Arc};

use dope::manifold::network::wire;
use dope::net;
use o3::{
    base::marker::ThreadBound,
    buffer::{pool, pool::owners},
    depot::capacity,
    mem::quota,
};
use wire::{domain, open};

use crate::error;
use crate::tls::receive::waiters::{self, sealed};
use crate::tls::{self, client, output::sealed::Storage, roles};

pub mod layout;

type Span<'a> = pool::Span<owners::Plain, pool::Borrowed<'a>>;

pub trait ReceivePool: Sized {
    type Warm;

    fn try_new(layout: pool::Layout, warm: Self::Warm) -> Result<Self, net::Resource>;
    fn has_space(&self) -> bool;
    fn try_borrow(&self) -> Result<Option<Span<'_>>, error::Error>;
}

impl ReceivePool for pool::Pool {
    type Warm = ();

    fn try_new(layout: pool::Layout, (): ()) -> Result<Self, net::Resource> {
        Self::try_from(layout).map_err(net::Resource::Exhausted)
    }

    fn has_space(&self) -> bool {
        self.available() != 0
    }

    fn try_borrow(&self) -> Result<Option<Span<'_>>, error::Error> {
        Ok(self.borrow())
    }
}

impl ReceivePool for pool::Growing {
    type Warm = num::NonZero<u32>;

    fn try_new(layout: pool::Layout, warm: Self::Warm) -> Result<Self, net::Resource> {
        Self::try_warm(layout, warm).map_err(net::Resource::Pool)
    }

    fn has_space(&self) -> bool {
        !self.is_full()
    }

    fn try_borrow(&self) -> Result<Option<Span<'_>>, error::Error> {
        self.try_borrow()
            .map_err(|cause| error::Error::Allocation(cause.into()))
    }
}

/// Worker-owned connection admission and reusable transport buffers.
pub struct Sessions<
    R: roles::Protocol = rustls::ServerConnection,
    ID: route::Identity = route::KeyTag<0>,
    P = pool::Pool,
> {
    pub(super) capacity: capacity::Count,
    pub(super) buffers: cell::OnceCell<Pools<P>>,
    role: marker::PhantomData<fn() -> (R, ID)>,
    _bound: ThreadBound,
}

impl<R: roles::Protocol, ID: route::Identity, P> Sessions<R, ID, P> {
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

    pub(super) fn publish(&self, init: Pools<P>) -> Result<&Pools<P>, net::BindingError> {
        let mut won = false;
        let bound = self.buffers.get_or_init(|| {
            won = true;
            init
        });
        if won {
            Ok(bound)
        } else {
            Err(net::BindingError::AlreadyBound)
        }
    }
}

pub struct Bound<
    'd,
    R: roles::Protocol = rustls::ServerConnection,
    ID: route::Identity = route::KeyTag<0>,
    P: ReceivePool = pool::Pool,
> {
    pub(super) config: Config<R, P>,
    pub(super) storage: &'d Sessions<R, ID, P>,
}

pub struct Config<R: roles::Protocol = rustls::ServerConnection, P: ReceivePool = pool::Pool> {
    pub(super) role: R::Config,
    pub(super) plan: layout::Plan,
    pub(super) warm: P::Warm,
    _bound: ThreadBound,
}

impl<R: roles::Protocol, P: ReceivePool> Config<R, P> {
    #[doc(hidden)]
    pub fn bind<'d, ID: route::Identity>(
        self,
        store: &'d Sessions<R, ID, P>,
    ) -> Bound<'d, R, ID, P> {
        Bound {
            config: self,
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

    pub const fn plan(&self) -> layout::Plan {
        self.plan
    }
}

impl<R: roles::Protocol> Config<R> {
    pub fn with_growth(self, warm: num::NonZero<u32>) -> Config<R, pool::Growing> {
        Config {
            role: self.role,
            plan: self.plan,
            warm,
            _bound: self._bound,
        }
    }
}

impl<R: roles::Protocol, ID: route::Identity, P: ReceivePool> domain::Plan<tls::Tls<R, P>, ID>
    for Config<R, P>
{
    type Error = convert::Infallible;

    fn bind<'d>(self, store: &'d Sessions<R, ID, P>) -> Result<Bound<'d, R, ID, P>, Self::Error>
    where
        tls::Tls<R, P>: 'd,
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
            warm: (),
            _bound: ThreadBound::NEW,
        }
    }
}

impl From<Arc<rustls::ServerConfig>> for Config<rustls::ServerConnection> {
    fn from(role: Arc<rustls::ServerConfig>) -> Self {
        Self {
            role,
            plan: layout::Plan::new(),
            warm: (),
            _bound: ThreadBound::NEW,
        }
    }
}

pub(super) struct Pools<P> {
    pub(super) recv: P,
    pub(super) sessions: quota::Ledger,
    pub(super) send: tls::SendPool,
}

pub struct Runtime<'w, 'd, R: roles::Protocol + 'w, ID: route::Identity + 'w, P = pool::Pool>
where
    'd: 'w,
{
    pub(super) pending: Option<(tls::Connection<'w, R, ID>, Storage<'w>)>,
    pub(super) buffers: &'w Pools<P>,
    pub(super) waiters: waiters::Queue<'d, ID>,
    pub(super) role: R::Config,
}

impl<ID: route::Identity, P> domain::Reconfigure
    for Runtime<'_, '_, rustls::ServerConnection, ID, P>
{
    type Config = Arc<rustls::ServerConfig>;

    /// Replaces future server policy and discards the cached opening.
    /// Admitted connections retain their policy.
    fn reconfigure(&mut self, config: Self::Config) {
        self.pending = None;
        self.role = config;
    }
}

impl<'w, 'd, R: roles::Protocol + 'w, ID: route::Identity + 'w, P: ReceivePool>
    open::Runtime<'w, 'd, tls::Tls<R, P>, ID> for Runtime<'w, 'd, R, ID, P>
{
    fn is_ready(&self) -> bool {
        self.waiters
            .ready(&self.buffers.recv, &self.buffers.send)
            .is_some()
    }

    fn retry_ready(&mut self, work: maint::Work<'_, 'd>) -> ControlFlow<()> {
        sealed::retry_ready(
            &mut self.waiters,
            &self.buffers.recv,
            &self.buffers.send,
            work,
        )
    }

    fn try_open(
        &mut self,
    ) -> Result<Option<(tls::Connection<'w, R, ID>, Storage<'w>)>, open::Error<'w, tls::Tls<R, P>>>
    {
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
            tls::Connection::new(conn, &self.buffers.send, lease, Storage { buffer: pending })
        });
        match opened {
            Ok(parts) => Ok(Some(parts)),
            Err(error::Error::BufferUnavailable) => Ok(None),
            Err(cause) => Err(open::Error::from_cause(cause)),
        }
    }

    fn retry(&mut self, wire: tls::Connection<'w, R, ID>, send: Storage<'w>) {
        self.pending = Some((wire, send));
    }
}
