use crate::{Backend, reactor::retry::Context};
use dope_sys::{
    Errno,
    io::socket::{self, option::Source as _},
};
use std::os::fd;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Attempt<T> {
    Ready(T),
    Blocked(Errno),
}

impl<T> Attempt<T> {
    pub fn send<C: Context<Outcome = T>, B>(
        write: &socket::Pending<C::Extent, B>,
        file: fd::BorrowedFd<'_>,
    ) -> Self {
        match write.send::<Backend, Errno, { libc::MSG_NOSIGNAL }>(file) {
            Err(errno) if errno.is_block() => Attempt::Blocked(errno),
            result => Attempt::Ready(C::sent(result)),
        }
    }

    pub fn connected<C: Context<Unit = T>>(file: fd::BorrowedFd<'_>) -> Self {
        let result = match Backend::take_error(file) {
            Ok(None) => Ok(()),
            Ok(Some(error)) if matches!(error.code().get(), libc::EINPROGRESS | libc::EALREADY) => {
                return Attempt::Blocked(error);
            }
            Ok(Some(error)) | Err(error) => Err(error),
        };
        Attempt::Ready(C::connected(result))
    }
}
