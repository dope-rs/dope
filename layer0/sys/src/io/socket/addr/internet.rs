use std::{mem, net};

use crate::io::socket::{
    self, Domain,
    addr::{Addr, Error, Socklen, Source},
};

/// Compact IPv4 or IPv6 storage retaining its selected native length.
#[derive(Clone, Copy)]
pub struct Internet {
    storage: Storage,
    len: Socklen,
}

#[derive(Clone, Copy)]
#[repr(C)]
union Storage {
    v4: libc::sockaddr_in,
    v6: libc::sockaddr_in6,
}

impl Internet {
    /// Decodes one native address without copying its borrowed storage.
    pub fn try_parse(bytes: &[u8]) -> Result<net::SocketAddr, Error> {
        socket::raw::parse(bytes)
    }

    pub fn from_std<S: Source>(address: &net::SocketAddr) -> Self {
        match address {
            net::SocketAddr::V4(address) => Self {
                storage: Storage {
                    v4: socket::raw::ipv4::<S>(address),
                },
                len: Socklen::of::<libc::sockaddr_in>(),
            },
            net::SocketAddr::V6(address) => Self {
                storage: Storage {
                    v6: socket::raw::ipv6::<S>(address),
                },
                len: Socklen::of::<libc::sockaddr_in6>(),
            },
        }
    }

    pub fn as_addr(&self) -> Addr<'_> {
        Addr::new(&self.storage, self.len)
    }

    pub fn domain(&self) -> Domain {
        if self.len.get() == mem::size_of::<libc::sockaddr_in>() {
            Domain::Inet4
        } else {
            Domain::Inet6
        }
    }
}

const _: () = assert!(mem::size_of::<Internet>() <= 32);
