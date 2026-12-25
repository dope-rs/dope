use std::{
    net,
    os::fd::{self, AsFd as _},
};

/// where the guests of one address stand in line
#[derive(Debug)]
pub enum Doors {
    /// a line for each worker
    Each(Vec<fd::OwnedFd>),
    /// one line for all workers: whom one takes, the others do not see
    One(fd::OwnedFd),
}

impl Doors {
    pub(super) fn files(&self) -> &[fd::OwnedFd] {
        use std::slice::from_ref;
        match self {
            Self::Each(files) => files,
            Self::One(file) => from_ref(file),
        }
    }

    /// whether a guest of `address` comes to these at `local` unless a closer listener exists
    pub(super) fn is_near(&self, local: net::SocketAddr, address: net::SocketAddr) -> bool {
        let [one, all] = [address, local].map(|at| at.ip().to_canonical());
        let is_open = || {
            use dope_sys::socket::option::Kind;
            use libc::{IPPROTO_IPV6, IPV6_V6ONLY};
            // the host may set IPV6_V6ONLY by default
            let hears =
                |file: &fd::OwnedFd| Kind::read(file.as_fd(), IPPROTO_IPV6, IPV6_V6ONLY) == Ok(0);
            one.is_ipv4() == all.is_ipv4() || all.is_ipv6() && self.files().iter().all(hears)
        };
        address.port() == local.port() && (one == all || all.is_unspecified() && is_open())
    }
}
