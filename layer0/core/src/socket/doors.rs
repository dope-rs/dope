use std::{
    net,
    os::fd::{self, AsFd as _},
};

/// the listeners at one address, one per worker
#[derive(Debug)]
pub struct Doors {
    pub files: Vec<fd::OwnedFd>,
    pub local: net::SocketAddr,
}

impl Doors {
    /// whether a connection to `address` lands here unless a closer listener exists
    pub(super) fn is_near(&self, address: net::SocketAddr) -> bool {
        let [one, all] = [address, self.local].map(|at| at.ip().to_canonical());
        let is_open = || {
            use dope_sys::socket::option::Kind;
            use libc::{IPPROTO_IPV6, IPV6_V6ONLY};
            // the host may set IPV6_V6ONLY by default
            let hears =
                |file: &fd::OwnedFd| Kind::read(file.as_fd(), IPPROTO_IPV6, IPV6_V6ONLY) == Ok(0);
            one.is_ipv4() == all.is_ipv4() || all.is_ipv6() && self.files.iter().all(hears)
        };
        address.port() == self.local.port() && (one == all || all.is_unspecified() && is_open())
    }
}
