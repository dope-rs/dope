use crate::{
    conn, errors,
    runtime::{mux, routing},
    security::qkdf,
    stream,
};
use conn::{id, life};
use life::{accept, initial, options, tls::Pool};
use mux::router;
use o3::mem::{Lease, lease, quota};
use router::routing::issuer;
use std::{convert::Infallible, marker, mem};

mod admit;
mod boundary;

pub(crate) use admit::Admit;
pub(crate) use boundary::Boundary;

/// Admission creates the transport and its capacity lease as one transition.
type Accepted<'d, const DOMAIN: u8, B, T> =
    Result<(conn::Machine<'d, DOMAIN, B>, Option<T>), errors::Connect>;

type Permit<'tls> = Lease<quota::Return<'tls>, lease::Open>;

/// Connection-owned TLS selected statically by [`router::Router`].
#[doc(hidden)]
pub struct Owned<R, E>(marker::PhantomData<fn() -> (R, E)>);

/// External handshake admission preserving the exact pool lifetime.
#[doc(hidden)]
pub struct Pooled<'tls, R, E, const LB: bool = false> {
    lifetime: marker::PhantomData<&'tls ()>,
    route: marker::PhantomData<fn() -> R>,
    identity: marker::PhantomData<fn() -> E>,
}

/// Server settings borrowed for exactly the admission pool's lifetime.
#[doc(hidden)]
pub struct PooledServer<'tls, const DOMAIN: u8> {
    pub(in crate::runtime) config: options::Options,
    pub(in crate::runtime) pool: &'tls Pool<accept::Authority<DOMAIN>>,
}

#[doc(hidden)]
pub struct ConfigRef<'a>(pub(in crate::runtime) &'a options::Options);

#[doc(hidden)]
pub struct ServerConfig<'a>(
    pub(in crate::runtime) &'a options::Options,
    pub(in crate::runtime) qkdf::Pair,
);

/// Compile-time coupling of identity, routing, admission, and send ownership.
#[doc(hidden)]
pub trait Mode<'d, const DOMAIN: u8>: Boundary {
    type Identity: id::Temporal;
    type Session;
    type Server;
    type LocalRoute: routing::LocalRoute;
    type Random: issuer::Source;

    fn config(server: &Self::Server) -> ConfigRef<'_>;
    fn authority(server: &Self::Server) -> &accept::Authority<DOMAIN>;

    fn accept<B: stream::Recv>(
        server: &Self::Server,
        ids: accept::Ids,
        config: ServerConfig<'_>,
    ) -> Accepted<'d, DOMAIN, B, Self::Session>;
}

impl<'d, R, G, const DOMAIN: u8> Mode<'d, DOMAIN> for Owned<R, G>
where
    R: routing::LocalRoute,
    G: issuer::Binding,
{
    type Identity = G::Identity;
    type Session = Infallible;
    type Server = accept::Authority<DOMAIN>;
    type LocalRoute = R;
    type Random = G::Authority;

    fn config(server: &Self::Server) -> ConfigRef<'_> {
        ConfigRef(server.options())
    }

    fn authority(server: &Self::Server) -> &accept::Authority<DOMAIN> {
        server
    }

    fn accept<B: stream::Recv>(
        server: &Self::Server,
        ids: accept::Ids,
        config: ServerConfig<'_>,
    ) -> Accepted<'d, DOMAIN, B, Self::Session> {
        let init = initial::Acceptor::new(ids, config.0);
        let conn = init.try_owned(server.config(), Some(config.1))?;
        Ok((conn, None))
    }
}

impl<'tls, 'd, R, G, const DOMAIN: u8, const LB: bool> Mode<'d, DOMAIN> for Pooled<'tls, R, G, LB>
where
    Self: Boundary,
    R: routing::LocalRoute,
    G: issuer::Binding,
{
    type Identity = G::Identity;
    type Session = Permit<'tls>;
    type Server = PooledServer<'tls, DOMAIN>;
    type LocalRoute = R;
    type Random = G::Authority;

    fn config(server: &Self::Server) -> ConfigRef<'_> {
        ConfigRef(&server.config)
    }

    fn authority(server: &Self::Server) -> &accept::Authority<DOMAIN> {
        server.pool.authority()
    }

    fn accept<B: stream::Recv>(
        server: &Self::Server,
        ids: accept::Ids,
        config: ServerConfig<'_>,
    ) -> Accepted<'d, DOMAIN, B, Self::Session> {
        let init = initial::Acceptor::new(ids, config.0);
        let permit = server.pool.permit().ok_or(errors::Connect::Capacity)?;
        let conn = init.try_owned(server.pool.authority().config(), Some(config.1))?;
        Ok((conn, Some(permit)))
    }
}

const _: () = assert!(mem::size_of::<Pooled<'static, routing::Plain, id::Driver<'static>>>() == 0);
