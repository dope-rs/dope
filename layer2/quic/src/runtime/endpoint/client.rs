use crate::proto::datagram;
use std::net;

use o3::depot::capacity;

use dope::core::driver;
use dope::manifold::network::datagram::Source;

use crate::conn::id;
use crate::runtime::endpoint::{self, config, owner};
use crate::runtime::mux::{self, app, auth, handler};
use crate::runtime::receive;
use crate::runtime::routing;

/// Single-use client socket and resource plan.
#[must_use = "a client plan must be consumed by one endpoint binding"]
pub struct Plan<const ID: u8, R: receive::Policy = receive::Copied> {
    bind: net::SocketAddr,
    endpoint: endpoint::Plan<ID, R>,
}

impl<const ID: u8, R: receive::Policy> Plan<ID, R> {
    pub fn new(bind: net::SocketAddr, config: config::Config) -> Result<Self, config::Error> {
        Ok(Self {
            bind,
            endpoint: endpoint::Plan::new(config)?,
        })
    }

    pub(crate) const fn capacity(&self) -> capacity::Limit<{ mux::MAX_CONNECTIONS }> {
        self.endpoint.mux().conns()
    }
}

impl<const ID: u8, R: receive::Policy> AsRef<endpoint::Plan<ID, R>> for Plan<ID, R> {
    fn as_ref(&self) -> &endpoint::Plan<ID, R> {
        &self.endpoint
    }
}

impl<const ID: u8, R: receive::Policy> Plan<ID, R> {
    pub fn bind<'pool, 'd, H, M>(
        self,
        events: H,
        driver: &mut driver::Local<'d>,
    ) -> endpoint::Bound<'d, ID, H, R, endpoint::Idle, M, datagram::Sealed<'pool>>
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        for<'h, 'peer> std::pin::Pin<&'h mut H>: crate::conn::wire::ingress::events::Sink<
            id::Handle<id::Driver<'d>, ID>,
            &'peer std::net::SocketAddr,
        >,
        M: owner::Binding<'d, ID>,
        M::Mode: auth::Mode<'d, ID, LocalRoute = routing::Plain, Random = <auth::Owned<routing::Plain, id::Driver<'d>> as auth::Mode<'d, ID>>::Random>,
{
        let socket =
            self.endpoint
                .open::<H, M, _>(Source::Bind(self.bind), driver, routing::Plain, None)?;
        Ok(endpoint::Endpoint::new(
            socket,
            events,
            endpoint::Idle::new(),
        ))
    }

    pub fn bind_app<'pool, 'd, H, A>(
        self,
        events: H,
        app: A,
        driver: &mut driver::Local<'d>,
    ) -> endpoint::Bound<'d, ID, H, R, endpoint::Run<A>, owner::Owned, datagram::Sealed<'pool>>
    where
        H: handler::Handler<'d, ID, R::Buffer<'d>, id::Driver<'d>>,
        for<'h, 'peer> std::pin::Pin<&'h mut H>: crate::conn::wire::ingress::events::Sink<
                id::Handle<id::Driver<'d>, ID>,
                &'peer std::net::SocketAddr,
            >,
        A: app::Driver<'d, H, ID, R::Buffer<'d>>,
    {
        let socket = self.endpoint.open::<H, owner::Owned, _>(
            Source::Bind(self.bind),
            driver,
            routing::Plain,
            None,
        )?;
        Ok(endpoint::Endpoint::new(
            socket,
            events,
            endpoint::Run::new(app),
        ))
    }
}

const _: () = {
    assert!(
        std::mem::size_of::<Plan<0, receive::Copied>>()
            == std::mem::size_of::<Plan<0, receive::Retained>>()
    );
};
