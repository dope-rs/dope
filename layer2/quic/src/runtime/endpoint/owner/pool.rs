use std::{net, pin::Pin};

use dope::core::driver;
use dope::manifold::network::datagram::Source;

use crate::conn::life::tls::servers;
use crate::conn::{id, wire::ingress::events};
use crate::proto::datagram;
use crate::runtime::endpoint::{self, owner, udp};
use crate::runtime::mux::{auth, handler};
use crate::runtime::receive;
use crate::runtime::routing;

pub struct Binding<'tls, const ID: u8> {
    pool: &'tls servers::Pool<ID>,
}

impl<'tls, const ID: u8> Binding<'tls, ID> {
    pub fn new(pool: &'tls servers::Pool<ID>) -> Self {
        Self { pool }
    }

    fn server(self, packet: datagram::Size) -> auth::PooledServer<'tls, ID> {
        let mut config = self.pool.authority().options().copy();
        config.cap_udp(packet);
        auth::PooledServer {
            config,
            pool: self.pool,
        }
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
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
        R: receive::Policy,
    {
        plan.admit(None)?;
        let server = self.server(plan.packet());
        let socket = plan.open::<H, owner::Pooled<'tls, routing::Plain>, _, _>(
            Source::Bind(bind),
            udp::Off,
            driver,
            routing::Plain,
            Some(server),
        )?;
        Ok(endpoint::Endpoint::new(
            socket,
            events,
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
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
        R: receive::Policy,
    {
        plan.admit(bind.framing())?;
        let server = self.server(plan.packet());
        let (lease, route) = bind.into_parts();
        let socket = plan.open::<H, owner::Pooled<'tls, routing::Routed>, _, _>(
            Source::Adopt(lease),
            udp::Off,
            driver,
            route,
            Some(server),
        )?;
        Ok(endpoint::Endpoint::new(
            socket,
            events,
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
        for<'h, 'peer> Pin<&'h mut H>:
            events::Sink<id::Handle<id::Driver<'d>, ID>, &'peer net::SocketAddr>,
        R: receive::Policy,
    {
        plan.admit(Some(bind.framing()))?;
        let server = self.server(plan.packet());
        let (address, route) = bind.into_parts();
        let socket = plan.open::<H, owner::Pooled<'tls, routing::SingleRoute>, _, _>(
            Source::Bind(address),
            udp::Off,
            driver,
            route,
            Some(server),
        )?;
        Ok(endpoint::Endpoint::new(
            socket,
            events,
            endpoint::Idle::new(),
        ))
    }
}
