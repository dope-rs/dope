use std::os::fd::{AsFd, BorrowedFd, OwnedFd};

use dope_sys::{
    Errno,
    io::socket::{self, Setup, accept, addr},
};

use crate::Backend;

#[derive(Debug)]
#[repr(transparent)]
pub struct Handle(pub(crate) OwnedFd);

impl AsFd for Handle {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.0.as_fd()
    }
}

const _: () = {
    assert!(size_of::<Handle>() == size_of::<OwnedFd>());
    assert!(align_of::<Handle>() == align_of::<OwnedFd>());
    assert!(size_of::<Option<Handle>>() == size_of::<OwnedFd>());
    assert!(align_of::<Option<Handle>>() == align_of::<OwnedFd>());
};

impl Handle {
    pub fn accept(&self, addr: Option<&mut addr::Storage>) -> Result<Self, accept::Error> {
        let file = <Backend as socket::raw::Source>::accept::<Errno>(self.as_fd(), addr)
            .map_err(accept::Error::Syscall)?;
        Backend::fresh(file.as_fd()).map_err(accept::Error::Setup)?;
        Ok(Self(file))
    }

    pub(crate) fn prepare(file: OwnedFd) -> Result<Self, Setup> {
        Backend::nosigpipe(file.as_fd()).map_err(Setup::sigpipe)?;
        Ok(Self(file))
    }
}
