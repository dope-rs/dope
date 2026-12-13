use std::{
    os::{fd, unix},
    path,
};

use dope_sys::{
    Errno,
    io::socket::{Domain, addr},
};

use crate::io::socket::{
    Bind, BindError, Listener, Prepared, StreamSpec, addr::prepared, install::Error,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Unix(addr::Unix);

impl Unix {
    pub fn from_path(path: &path::Path) -> Result<Self, addr::PathError> {
        let bytes = unix::ffi::OsStrExt::as_bytes(path.as_os_str());
        addr::Unix::from_path::<crate::Backend>(bytes).map(Self)
    }

    pub fn listen(self) -> Result<Listener<Self>, BindError> {
        Ok(Listener::new(Listener::open(&self)?, self))
    }
}

impl From<&Self> for Unix {
    fn from(address: &Self) -> Self {
        *address
    }
}

impl prepared::Sealed for Unix {
    fn local(
        &self,
        _: fd::BorrowedFd<'_>,
    ) -> Result<Result<Self, addr::Error>, addr::Local<Errno>> {
        Ok(Ok(*self))
    }
}

impl Prepared for Unix {
    type Local = Self;

    fn view(&self) -> prepared::View<'_> {
        prepared::View(self.0.as_addr())
    }

    fn stream_spec(&self) -> StreamSpec {
        StreamSpec(Domain::Unix)
    }
}

impl prepared::Open<()> for Unix {
    type Tuning = ();

    fn admit((): &()) -> Result<(), Error> {
        Ok(())
    }

    fn tune(&self, _: fd::BorrowedFd<'_>, (): &(), (): ()) -> Result<(), Error> {
        Ok(())
    }
}

impl Bind for Unix {}

const _: () = {
    assert!(size_of::<addr::Unix>() == size_of::<Unix>());
    assert!(size_of::<Unix>() < size_of::<addr::Storage<addr::Socklen>>());
};
