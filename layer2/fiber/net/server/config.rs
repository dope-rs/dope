use crate::manifold::network::listener::config;
use dope::net;
use dope::net::link::egress;
pub struct Config<T: net::Listen, R> {
    pub direct_flights: config::Flights,
    pub stream: T::StreamConfig,
    pub egress: egress::Config,
    pub bound: T::BoundListener,
    pub wire: R,
}
