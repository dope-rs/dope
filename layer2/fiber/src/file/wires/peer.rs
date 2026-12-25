use crate::file::wires;
use dope::socket;
use std::{net, path};

/// who is dialled: a socket of this host by its path, or an address
#[derive(Clone, Copy, Debug)]
pub enum Peer<'a> {
    Unix(&'a path::Path),
    Inet(net::SocketAddr),
}

impl Peer<'_> {
    pub(super) fn read(self) -> Result<socket::Peer, wires::Fault> {
        Ok(match self {
            Self::Unix(path) => {
                use dope::socket::Unix;
                let path = Unix::try_from(path).map_err(wires::Fault::Path)?;
                socket::Peer::Unix(path)
            }
            Self::Inet(address) => socket::Peer::Inet((&address).into()),
        })
    }
}

impl<'a, P: AsRef<path::Path> + ?Sized> From<&'a P> for Peer<'a> {
    fn from(path: &'a P) -> Self {
        Self::Unix(path.as_ref())
    }
}

impl From<net::SocketAddr> for Peer<'_> {
    fn from(address: net::SocketAddr) -> Self {
        Self::Inet(address)
    }
}
