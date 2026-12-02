use o3::base::cell::region::Identity;

use std::net;
use std::pin;
use std::time;

use crate::conn::id;
use crate::conn::life;
use crate::conn::life::options;
use crate::conn::life::tls::clients;
use crate::errors;
use crate::proto::datagram;
use crate::runtime::endpoint::{self, owner};
use crate::runtime::mux::handler;
use crate::runtime::receive::Storage;
use crate::runtime::routing;

/// One client endpoint retains its driver, packet pool, and selected TLS binding.
type Bound<'pool, 'd, const ID: u8, H, B, M> = endpoint::Endpoint<
    'd,
    ID,
    H,
    B,
    endpoint::Idle,
    M,
    endpoint::Native<'d, ID, H, B, datagram::Sealed<'pool>>,
>;

/// TLS auth retained by one client endpoint.
#[doc(hidden)]
pub trait Mode: Sized {
    type Binding;

    fn connect<'pool, 'd, const ID: u8, H, B, R>(
        &self,
        scope: Identity<'_>,
        ep: pin::Pin<&mut Bound<'pool, 'd, ID, H, B, Self::Binding>>,
        addr: net::SocketAddr,
        config: options::Options,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect>
    where
        H: handler::Handler<'d, ID, B, id::Driver<'d>>,
        B: Storage<'d>,
        R: routing::PeerRoute,
        Self::Binding: owner::Binding<'d, ID>;

    fn reconnect<'pool, 'd, const ID: u8, H, B, R>(
        &self,
        scope: Identity<'_>,
        ep: pin::Pin<&mut Bound<'pool, 'd, ID, H, B, Self::Binding>>,
        config: options::Options,
        again: life::Reconnect,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Reconnect>
    where
        H: handler::Handler<'d, ID, B, id::Driver<'d>>,
        B: Storage<'d>,
        R: routing::PeerRoute,
        Self::Binding: owner::Binding<'d, ID>;
}

/// Native TLS auth retained by one configured endpoint.
#[repr(transparent)]
pub struct Owned(clients::Authority);

impl Owned {
    pub(super) fn new(auth: clients::Authority) -> Self {
        Self(auth)
    }
}

impl Mode for Owned {
    type Binding = owner::Owned;

    fn connect<'pool, 'd, const ID: u8, H, B, R>(
        &self,
        scope: Identity<'_>,
        ep: pin::Pin<&mut Bound<'pool, 'd, ID, H, B, Self::Binding>>,
        addr: net::SocketAddr,
        mut config: options::Options,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect>
    where
        H: handler::Handler<'d, ID, B, id::Driver<'d>>,
        B: Storage<'d>,
        R: routing::PeerRoute,
    {
        let this = ep.project();
        config.cap_udp(this.transport.packet);
        let mux = this.mux.project();
        let ceiling = mux.state.outgoing.bytes_capacity;
        mux.state.route_in(
            mux.handler,
            scope,
            ceiling,
            addr,
            &self.0,
            config,
            route,
            now,
        )
    }

    fn reconnect<'pool, 'd, const ID: u8, H, B, R>(
        &self,
        scope: Identity<'_>,
        ep: pin::Pin<&mut Bound<'pool, 'd, ID, H, B, Self::Binding>>,
        mut config: options::Options,
        again: life::Reconnect,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Reconnect>
    where
        H: handler::Handler<'d, ID, B, id::Driver<'d>>,
        B: Storage<'d>,
        R: routing::PeerRoute,
    {
        if !self.0.matches(again.auth()) {
            return Err(errors::Reconnect::retained(
                errors::Preflight::AuthorityMismatch,
                again,
            ));
        }
        let this = ep.project();
        config.cap_udp(this.transport.packet);
        let mux = this.mux.project();
        let ceiling = mux.state.outgoing.bytes_capacity;
        mux.state
            .reconnect_in(mux.handler, scope, ceiling, (), config, again, route, now)
    }
}

/// Borrow of external TLS auth and handshake admission.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Pooled<'tls>(&'tls clients::Pool);

impl<'tls> Pooled<'tls> {
    pub(super) fn new(pool: &'tls clients::Pool) -> Self {
        Self(pool)
    }
}

impl<'tls> Mode for Pooled<'tls> {
    type Binding = owner::Pooled<'tls>;

    fn connect<'pool, 'd, const ID: u8, H, B, R>(
        &self,
        scope: Identity<'_>,
        ep: pin::Pin<&mut Bound<'pool, 'd, ID, H, B, Self::Binding>>,
        addr: net::SocketAddr,
        mut config: options::Options,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Connect>
    where
        H: handler::Handler<'d, ID, B, id::Driver<'d>>,
        B: Storage<'d>,
        R: routing::PeerRoute,
    {
        let this = ep.project();
        config.cap_udp(this.transport.packet);
        let mux = this.mux.project();
        let ceiling = mux.state.outgoing.bytes_capacity;
        mux.state.route_in(
            mux.handler,
            scope,
            ceiling,
            addr,
            self.0,
            config,
            route,
            now,
        )
    }

    fn reconnect<'pool, 'd, const ID: u8, H, B, R>(
        &self,
        scope: Identity<'_>,
        ep: pin::Pin<&mut Bound<'pool, 'd, ID, H, B, Self::Binding>>,
        mut config: options::Options,
        again: life::Reconnect,
        route: R,
        now: time::Instant,
    ) -> Result<id::Handle<id::Driver<'d>, ID>, errors::Reconnect>
    where
        H: handler::Handler<'d, ID, B, id::Driver<'d>>,
        B: Storage<'d>,
        R: routing::PeerRoute,
    {
        let this = ep.project();
        config.cap_udp(this.transport.packet);
        let mux = this.mux.project();
        let ceiling = mux.state.outgoing.bytes_capacity;
        mux.state.reconnect_in(
            mux.handler,
            scope,
            ceiling,
            self.0,
            config,
            again,
            route,
            now,
        )
    }
}
