use std::{net, time};

use dope::manifold::service::address::Set;

#[derive(Debug)]
pub(crate) struct Answer<const N: usize> {
    pub(crate) addresses: Set<net::IpAddr, N>,
    pub(crate) started_at: time::Instant,
    pub(crate) completed_at: time::Instant,
    pub(crate) valid_until: time::Instant,
}
