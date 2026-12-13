use crate::{
    Backend,
    sockets::reuse::{Installer, program},
};
use dope_sys::{
    Errno,
    io::socket::route::{Plan, Source, count::Index},
};
use std::os::fd::BorrowedFd;

impl Source for Backend {
    type Storage = [libc::sock_filter; program::MAX];
    type Install<'a> = Installer<'a>;
    type Lease<'a> = BorrowedFd<'a>;

    const STORAGE: Self::Storage = [program::EMPTY; program::MAX];

    fn try_prepare(filter: &mut Self::Storage, plan: Plan) -> Result<Self::Install<'_>, Plan> {
        Ok(Installer {
            plan,
            filter: program::build(filter, plan, Some(Index::ZERO)),
        })
    }

    fn try_lease(socket: BorrowedFd<'_>) -> Result<Self::Lease<'_>, Errno> {
        Ok(socket)
    }
}
