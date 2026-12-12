use std::os::fd;

use dope_sys::{Errno, io::socket::addr};

use crate::io::socket::{Prepared, install::Error};

pub trait Sealed {
    fn local(
        &self,
        fd: fd::BorrowedFd<'_>,
    ) -> Result<Result<<Self as Prepared>::Local, addr::Error>, addr::Local<Errno>>
    where
        Self: Prepared;
}

pub trait Open<P>: Sealed {
    type Tuning;

    fn admit(policy: &P) -> Result<Self::Tuning, Error>;

    fn tune(
        &self,
        fd: fd::BorrowedFd<'_>,
        policy: &P,
        tuning: Self::Tuning,
    ) -> Result<(), Error>;
}
