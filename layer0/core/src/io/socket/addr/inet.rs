use std::{mem::MaybeUninit, net, os::fd};

use dope_sys::{
    Errno,
    io::socket::{Fresh, addr},
};

use crate::{
    Backend,
    io::socket::{BindError, Prepared, StreamSpec, addr::prepared},
};

#[derive(Clone, Copy)]
pub struct Inet {
    native: addr::Internet,
}

/// An affine TCP listener retaining its established role and local address.
#[must_use]
pub struct Listener {
    fd: Fresh<Backend>,
    local_addr: net::SocketAddr,
}

impl Listener {
    /// Creates a listening TCP socket before it is transferred to a driver.
    pub fn bind(addr: net::SocketAddr) -> Result<Self, BindError> {
        let address = Inet::from(&addr);
        let fd = Fresh::open(address.native.domain()).map_err(BindError::Socket)?;
        fd.bind(address.native.as_addr()).map_err(BindError::Bind)?;
        fd.listen().map_err(BindError::Listen)?;
        let local = fd
            .local(&mut addr::Storage::empty())
            .map_err(BindError::LocalAddress)?
            .into_std()
            .map_err(BindError::Address)?;
        Ok(Self {
            fd,
            local_addr: local,
        })
    }

    pub const fn local_addr(&self) -> net::SocketAddr {
        self.local_addr
    }

    pub(in crate::io::socket) fn into_parts(self) -> (Fresh<Backend>, net::SocketAddr) {
        (self.fd, self.local_addr)
    }
}

impl Inet {
    pub fn from_std<'out>(
        address: &net::SocketAddr,
        out: &'out mut MaybeUninit<Self>,
    ) -> &'out mut Self {
        out.write(Self {
            native: addr::Internet::from_std::<Backend>(address),
        })
    }
}

impl From<&net::SocketAddr> for Inet {
    fn from(address: &net::SocketAddr) -> Self {
        *Self::from_std(address, &mut MaybeUninit::uninit())
    }
}

impl prepared::Sealed for Inet {}

impl Prepared for Inet {
    fn view(&self) -> prepared::View<'_> {
        prepared::View(self.native.as_addr())
    }

    fn stream_spec(&self) -> StreamSpec {
        StreamSpec(self.native.domain())
    }
}

const _: () = assert!(size_of::<Inet>() <= 32);

impl Inet {
    /// Connects the caller's existing socket to this retained address.
    pub fn try_connect(&self, fd: fd::BorrowedFd<'_>) -> Result<(), crate::Errno> {
        self.view().native().try_connect::<Backend, Errno>(fd)
    }
}
