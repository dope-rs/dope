use std::os::fd;

use o3::buffer::bytes::{self, bounded};

use crate::{
    Errno,
    io::{
        reactor::retry::{Attempt, Context},
        socket::msg,
    },
};

/// A pending send whose borrowed inputs remain owned by its driver flight.
pub trait Send<C: Context>: Sized {
    fn bytes(input: bytes::Prefix<'_, { bounded::MAX }>) -> Self;
    fn message(header: &msg::Header) -> Self;

    /// # Safety
    /// The original input and every message pointee remain initialized, immutable, and live.
    /// Message iovecs and total bytes satisfy the original admitted ABI bounds.
    unsafe fn attempt(&self, file: fd::BorrowedFd<'_>) -> Attempt<C::Outcome>;

    fn connected(file: fd::BorrowedFd<'_>) -> Result<Attempt<C::Unit>, Errno>;
}
