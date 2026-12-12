use crate::core::driver::route::table::conn::Capacity;
use crate::core::io::socket;
use crate::manifold::app::env::{self, quota};
use crate::manifold::network::listener;
use crate::manifold::network::listener::config;
use crate::manifold::timing;
use dope::core::driver::route::Identity;
use dope::manifold::network::wire;
use dope::net;
use dope::net::link::egress;
pub struct Config<T: net::Listen, R> {
    pub direct_flights: config::Flights,
    pub bind: T::Addr,
    pub backlog: socket::Backlog,
    pub stream: T::StreamConfig,
    pub transport: T::ListenerConfig,
    pub egress: egress::Config,
    pub bound: T::BoundListener,
    pub wire: R,
}

impl<T: net::Listen<Prepared: quota::Family>, R> Config<T, R> {
    pub(super) fn prepare<'w, W: wire::Spec, ID: Identity>(
        self,
        cap: Capacity,
    ) -> listener::Install<'w, ID, env::Bundle<T, W, timing::Balanced>, R> {
        let config = config::Prepared {
            per_ip: Default::default(),
            connections: cap,
            direct_flights: self.direct_flights,
            bind: self.bind,
            backlog: self.backlog,
            stream: self.stream,
            transport: self.transport,
            egress: self.egress,
        };
        listener::Install::new(config, self.wire).with_bound(Some(self.bound))
    }
}
