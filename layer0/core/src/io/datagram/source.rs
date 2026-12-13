use std::{borrow::Borrow, net};

use dope_sys::io::socket::msg::source::{self, Source as _};

use crate::Backend;

/// A destination and its once-selected source, retained for every datagram.
#[derive(Clone, Copy)]
pub struct Source {
    peer: net::SocketAddr,
    control: Control,
}

/// Immutable native ancillary bytes copied into the submitted message owner.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Control(<Backend as source::Source>::Control);

impl Source {
    /// Selects the source IP and scope without occupying the endpoint's port.
    pub fn try_new(bind: net::SocketAddr, peer: net::SocketAddr) -> Result<Self, source::Error> {
        Ok(Self {
            peer,
            control: Control(Backend::source(bind, peer)?),
        })
    }

    pub const fn peer(&self) -> net::SocketAddr {
        self.peer
    }

    pub const fn control(&self) -> Control {
        self.control
    }
}

impl Borrow<net::SocketAddr> for Source {
    fn borrow(&self) -> &net::SocketAddr {
        &self.peer
    }
}

impl AsRef<[u8]> for Control {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

const _: () = assert!(size_of::<Source>() == size_of::<(net::SocketAddr, Control)>());
