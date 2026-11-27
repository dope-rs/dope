use std::net;

use dope::core::driver;
use dope::manifold::network::datagram::Source;

use crate::conn::id;
use crate::conn::life::tls::servers;
use crate::proto::datagram;
use crate::runtime::endpoint::{self, owner};
use crate::runtime::mux::{builder, handler, router};
use crate::runtime::receive;
use crate::runtime::routing;
use handler::hook::{
    set::Dispatch,
    wire::{cert, packet},
};

pub struct Binding<'tls, const ID: u8> {
    pool: &'tls servers::Pool<ID>,
}

impl<'tls, const ID: u8> Binding<'tls, ID> {
    pub fn new(pool: &'tls servers::Pool<ID>) -> Self {
        Self { pool }
    }

    pub fn bind<'pool, 'd, H, R>(
        self,
        bind: net::SocketAddr,
        events: H,
        plan: endpoint::Plan<ID, R>,
        driver: &mut driver::Local<'d>,
    ) -> endpoint::Bound<
        'd,
        ID,
        H,
        R,
        endpoint::Idle,
        owner::Pooled<'tls, routing::Plain>,
        datagram::Sealed<'pool>,
    >
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        H: cert::Sink<ID, id::Driver<'d>>,
        <H::Events as Dispatch<'d, H, ID, R::Buffer<'d>, id::Driver<'d>>>::Packet:
            packet::Mode<'d, H, ID, R::Buffer<'d>, id::Driver<'d>, Output = ()>,
        R: receive::Policy,
    {
        plan.admit(None)?;
        let mut opts = self.pool.authority().options().copy();
        opts.cap_udp(plan.packet());
        let mux = builder::Builder::from_pool(events, opts, self.pool, routing::Plain, plan.mux())
            .bind(driver)
            .map_err(endpoint::BindError::Mux)?;
        let router::Router { state, handler } = mux;
        let socket = plan.open::<H, owner::Pooled<'tls, routing::Plain>, _>(
            Source::Bind(bind),
            driver,
            state,
        )?;
        Ok(endpoint::Endpoint::new(
            socket,
            handler,
            endpoint::Idle::new(),
        ))
    }

    pub fn bind_routed<'pool, 'd, 'g: 'd, H, R>(
        self,
        bind: routing::Binding<'g>,
        events: H,
        plan: endpoint::Plan<ID, R>,
        driver: &mut driver::Local<'d>,
    ) -> endpoint::Bound<
        'd,
        ID,
        H,
        R,
        endpoint::Idle,
        owner::Pooled<'tls, routing::Routed>,
        datagram::Sealed<'pool>,
    >
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        H: cert::Sink<ID, id::Driver<'d>>,
        <H::Events as Dispatch<'d, H, ID, R::Buffer<'d>, id::Driver<'d>>>::Packet:
            packet::Mode<'d, H, ID, R::Buffer<'d>, id::Driver<'d>, Output = ()>,
        R: receive::Policy,
    {
        plan.admit(bind.framing())?;
        let mut opts = self.pool.authority().options().copy();
        opts.cap_udp(plan.packet());
        let (lease, route) = bind.into_parts();
        let mux = builder::Builder::from_pool(events, opts, self.pool, route, plan.mux())
            .bind(driver)
            .map_err(endpoint::BindError::Mux)?;
        let router::Router { state, handler } = mux;
        let socket = plan.open::<H, owner::Pooled<'tls, routing::Routed>, _>(
            Source::Adopt(lease),
            driver,
            state,
        )?;
        Ok(endpoint::Endpoint::new(
            socket,
            handler,
            endpoint::Idle::new(),
        ))
    }

    pub fn bind_single<'pool, 'd, H, R>(
        self,
        bind: routing::Single,
        events: H,
        plan: endpoint::Plan<ID, R>,
        driver: &mut driver::Local<'d>,
    ) -> endpoint::Bound<
        'd,
        ID,
        H,
        R,
        endpoint::Idle,
        owner::Pooled<'tls, routing::SingleRoute>,
        datagram::Sealed<'pool>,
    >
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        H: cert::Sink<ID, id::Driver<'d>>,
        <H::Events as Dispatch<'d, H, ID, R::Buffer<'d>, id::Driver<'d>>>::Packet:
            packet::Mode<'d, H, ID, R::Buffer<'d>, id::Driver<'d>, Output = ()>,
        R: receive::Policy,
    {
        plan.admit(Some(bind.framing()))?;
        let mut opts = self.pool.authority().options().copy();
        opts.cap_udp(plan.packet());
        let (address, route) = bind.into_parts();
        let mux = builder::Builder::from_pool(events, opts, self.pool, route, plan.mux())
            .bind(driver)
            .map_err(endpoint::BindError::Mux)?;
        let router::Router { state, handler } = mux;
        let socket = plan.open::<H, owner::Pooled<'tls, routing::SingleRoute>, _>(
            Source::Bind(address),
            driver,
            state,
        )?;
        Ok(endpoint::Endpoint::new(
            socket,
            handler,
            endpoint::Idle::new(),
        ))
    }
}
