use dope_sys::{kernel, socket::addr};
use std::os::fd;

/// who is dialled: a socket of this host, or an address
#[derive(Clone, Copy)]
pub enum Peer {
    Unix(crate::socket::Unix),
    Inet(addr::Internet),
}

impl Peer {
    /// a socket of ours that may dial it
    pub fn socket(&self) -> Result<fd::OwnedFd, kernel::Error> {
        use dope_sys::socket::{Domain, Prepare as _};
        use native::Host;
        Host::dial(match self {
            Self::Unix(_) => Domain::Unix,
            Self::Inet(address) => address.domain(),
        })
    }

    pub(crate) fn as_addr(&self) -> dope_sys::socket::Addr<'_> {
        match self {
            Self::Unix(path) => path.0.as_addr(),
            Self::Inet(address) => address.as_addr(),
        }
    }
}
