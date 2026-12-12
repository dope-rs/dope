use std::{net, os::fd};

use dope_sys::{Errno, io::socket::addr};

mod sealed;

pub(crate) use sealed::{Open, Sealed};

use crate::io::socket::StreamSpec;

/// Validated, byte-stable storage for a retained socket operation.
pub trait Prepared: Sealed + Copy {
    type Local: Copy;

    fn view(&self) -> View<'_>;

    fn stream_spec(&self) -> StreamSpec;
}

pub trait Bind<P = ()>: Prepared + Open<P> {}

/// A validated address borrowed for one socket operation.
pub struct View<'a>(pub(crate) addr::Addr<'a>);

impl<'a> View<'a> {
    /// Reads the local address into the caller's storage.
    pub fn local(
        fd: fd::BorrowedFd<'_>,
        storage: &'a mut addr::Storage,
    ) -> Result<Self, addr::Local<Errno>> {
        addr::Addr::local::<crate::Backend, Errno>(fd, storage).map(Self)
    }

    pub fn into_std(self) -> Result<net::SocketAddr, addr::Error> {
        self.0.into_std()
    }

    pub(crate) fn native(self) -> addr::Addr<'a> {
        self.0
    }
}
