use std::os::fd::{AsFd as _, OwnedFd};

use dope_sys::{
    Cloexec, Errno, Nonblock,
    io::{
        fd::Fd as _,
        socket::{self, Create, Domain, Kind, Setup, Socket as _, accept, addr},
    },
};

use crate::{Backend, sockets::Handle};

impl socket::raw::Open for Handle {
    /// The fresh socket has no mutable status flags to preserve.
    fn open(domain: Domain, kind: Kind) -> Result<Self, Create> {
        let file =
            Backend::try_open::<Errno>(domain.raw(), kind.raw(), 0).map_err(Create::socket)?;
        Backend::cloexec(file.as_fd())
            .map_err(Setup::cloexec)
            .map_err(Create::setup)?;
        Backend::set_retry::<{ libc::F_SETFL }, Errno>(file.as_fd(), libc::O_NONBLOCK)
            .map_err(Nonblock::Set)
            .map_err(Setup::nonblock)
            .map_err(Create::setup)?;
        Handle::prepare(file).map_err(Create::setup)
    }

    fn adopt(file: OwnedFd) -> Result<Self, Setup> {
        Backend::update::<Cloexec>(file.as_fd()).map_err(Setup::cloexec)?;
        Backend::update::<Nonblock>(file.as_fd()).map_err(Setup::nonblock)?;
        Handle::prepare(file)
    }

    fn accept(&self, addr: Option<&mut addr::Storage>) -> Result<Self, accept::Error> {
        let file = <Backend as socket::raw::Source>::accept::<Errno>(self.as_fd(), addr)
            .map_err(accept::Error::Syscall)?;
        Backend::cloexec(file.as_fd()).map_err(accept::Error::Cloexec)?;
        Backend::set_retry::<{ libc::F_SETFL }, Errno>(file.as_fd(), libc::O_NONBLOCK)
            .map_err(Nonblock::Set)
            .map_err(Setup::nonblock)
            .map_err(accept::Error::Setup)?;
        Ok(Self(file))
    }
}
