use o3::{
    alloc,
    depot::{capacity, heap},
};
use std::net;
use std::num;

use dope::core::{driver, executor};

use crate::client;
use crate::client::life;
use crate::client::protocol;
use crate::client::sealed::Store;
use crate::conn::id;
use crate::conn::life::tls::clients;
use crate::runtime::endpoint;
use crate::runtime::endpoint::{owner, udp};
use crate::runtime::mux;
use crate::runtime::mux::auth::{self, Mode, Owned};
use crate::runtime::receive;
use crate::runtime::routing::{self, lb};
use endpoint::client::Plan;
use life::topology;

/// Exact failure while validating or binding a client topology.
#[derive(Debug)]
pub enum Error {
    Storage(heap::Error<capacity::Limit<{ mux::MAX_CONNECTIONS }>>),
    Reverse(alloc::Error),
    EmptyTopology,
    EventBudget,
    RetryBudget,
    EndpointCount {
        capacity: capacity::Limit<{ mux::MAX_CONNECTIONS }>,
        endpoints: usize,
    },
    Endpoint(endpoint::BindError),
}

pub(super) struct WorkLimits {
    pub(super) events: num::NonZero<usize>,
    pub(super) retries: num::NonZero<usize>,
}

impl WorkLimits {
    fn new(events: usize, retries: usize) -> Result<Self, Error> {
        let events = num::NonZero::<usize>::new(events).ok_or(Error::EventBudget)?;
        if events.get() > mux::MAX_OUTGOING_CAPACITY {
            return Err(Error::EventBudget);
        }
        let retries = num::NonZero::<usize>::new(retries).ok_or(Error::RetryBudget)?;
        if retries.get() > mux::MAX_OUTGOING_CAPACITY {
            return Err(Error::RetryBudget);
        }
        Ok(Self { events, retries })
    }
}

/// Admitted shard count and CID format for a dense client topology.
pub trait Dense<A>: routing::Sealed {
    type Route: routing::PeerRoute;

    fn count(self) -> routing::Count;
}

impl<A> Dense<A> for routing::Plain {
    type Route = routing::Plain;

    fn count(self) -> routing::Count {
        routing::Count::MIN
    }
}

impl Dense<&clients::Pool> for routing::Count {
    type Route = routing::Shard;

    fn count(self) -> routing::Count {
        self
    }
}

pub struct Routed<'tls>(pub &'tls clients::Pool);

impl Dense<Routed<'_>> for routing::Count {
    type Route = routing::Shard;

    fn count(self) -> routing::Count {
        self
    }
}

impl<'d, 'tls, const ID: u8> owner::Binding<'d, ID> for Routed<'tls> {
    type Mode = auth::Pooled<'tls, routing::Routed<routing::Direct, lb::Key>, id::Driver<'d>, true>;
}

pub struct Builder<P, A, B, C, R: routing::PeerRoute = routing::Plain> {
    topology: topology::Topology<A, R>,
    config_provider: C,
    protocol: P,
    backoff: B,
    config: client::Config,
}

impl<P, A, B, C> Builder<P, A, B, C, routing::Plain> {
    pub fn flat(
        peers: Vec<client::EndpointSpec<A>>,
        configs: C,
        protocol: P,
        backoff: B,
        config: client::Config,
    ) -> Self {
        Self::new(
            topology::Topology::Flat(peers.into_boxed_slice(), routing::Plain),
            configs,
            protocol,
            backoff,
            config,
        )
    }

    pub fn dense<S: Dense<A>>(
        paths: Vec<net::SocketAddr>,
        auth: A,
        shards: S,
        configs: C,
        protocol: P,
        backoff: B,
        config: client::Config,
    ) -> Result<Builder<P, A, B, C, S::Route>, Error> {
        let topology = topology::Topology::dense(paths, auth, shards)?;
        Ok(Builder::new(topology, configs, protocol, backoff, config))
    }
}

impl<P, A, B, C, R: routing::PeerRoute> Builder<P, A, B, C, R> {
    fn new(
        topology: topology::Topology<A, R>,
        configs: C,
        protocol: P,
        backoff: B,
        config: client::Config,
    ) -> Self {
        Self {
            topology,
            config_provider: configs,
            protocol,
            backoff,
            config,
        }
    }

    pub fn bind<'pool, 'd, const ID: u8>(
        self,
        endpoint: Plan<
            ID,
            impl receive::Policy<Buffer<'d> = P::Receive>,
            udp::Off,
            impl routing::Socket<Route = <A::Mode as Mode<'d, ID>>::LocalRoute> + 'd,
        >,
        driver: &mut driver::Local<'d>,
        seed: crate::Seed<'d, ID>,
        domains: &'d mut crate::Domains,
    ) -> Result<client::Dialer<'pool, 'd, ID, P, B, A, C, R>, Error>
    where
        P: protocol::Protocol<'d>,
        B: client::Backoff,
        A: owner::Binding<'d, ID>,
        A::Mode:
            Mode<'d, ID, Random = <Owned<routing::Plain, id::Driver<'d>> as Mode<'d, ID>>::Random>,
        C: client::ConfigSource,
        client::Dialer<'pool, 'd, ID, P, B, A, C, R>: executor::raw::App<'d>,
    {
        let work = WorkLimits::new(self.config.event_budget, self.config.retry_budget)?;
        let capacity = endpoint.capacity();
        if capacity.get() != self.topology.len() {
            return Err(Error::EndpointCount {
                capacity,
                endpoints: self.topology.len(),
            });
        }
        let now = driver.driver_ref().clock().now().into_raw();
        let state = Store::try_new(capacity, now)?;
        let bridge = client::Bridge::new(self.protocol, state, self.backoff);
        let endpoint = endpoint
            .bind::<_, A>(bridge, driver, seed, domains)
            .map_err(Error::Endpoint)?;
        Ok(client::Dialer {
            endpoint,
            topology: self.topology,
            config: self.config_provider,
            limits: work,
        })
    }
}
