use std::os::fd;

use crate::{
    Errno,
    io::socket::route::{Attach, Plan},
};

/// Selects routing authority without exposing the native program owner.
pub trait Source {
    type Storage;
    type Install<'a>: Attach;
    type Lease<'a>: fd::AsFd;

    const STORAGE: Self::Storage;

    fn try_prepare(storage: &mut Self::Storage, plan: Plan) -> Result<Self::Install<'_>, Plan>;
    fn try_lease(socket: fd::BorrowedFd<'_>) -> Result<Self::Lease<'_>, Errno>;
}
