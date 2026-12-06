use crate::{
    Backend,
    output::{Data, Payload},
};
use dope_sys::{
    Errno,
    io::{
        reactor::retry::{self, Attempt},
        socket::{self, msg::Header, option::Source as _},
    },
};
use o3::buffer::bytes::{self, bounded::MAX};
use std::os::fd;

impl<C: retry::Context> retry::raw::Send<C> for Data<C> {
    fn bytes(input: bytes::Prefix<'_, { MAX }>) -> Self {
        let len = input.len::<{ MAX as u32 }>().into();
        Self(Payload::Bytes {
            ptr: input.as_slice().as_ptr(),
            len,
        })
    }

    fn message(header: &Header) -> Self {
        Self(Payload::Message { msg: header })
    }

    unsafe fn attempt(&self, file: fd::BorrowedFd<'_>) -> Attempt<C::Outcome> {
        // SAFETY: the flight retains the admitted bytes or the header and all its pointees.
        let result = unsafe {
            match &self.0 {
                Payload::Bytes { ptr, len } => {
                    <Backend as socket::raw::Source>::send::<C::Extent, Errno>(file, *ptr, *len)
                }
                Payload::Message { msg } => {
                    <Backend as socket::raw::Source>::sendmsg(file, &**msg, libc::MSG_NOSIGNAL)
                        .map(Into::into)
                }
            }
        };
        match result {
            Ok(count) => Attempt::Ready(C::sent(Ok(count))),
            Err(errno) if errno.is_block() => Attempt::Blocked(errno),
            Err(errno) => Attempt::Ready(C::sent(Err(errno))),
        }
    }

    fn connected(file: fd::BorrowedFd<'_>) -> Result<Attempt<C::Unit>, Errno> {
        Ok(match Backend::take_error(file)? {
            None => Attempt::Ready(C::connected(Ok(()))),
            Some(error) if matches!(error.code().get(), libc::EINPROGRESS | libc::EALREADY) => {
                Attempt::Blocked(error)
            }
            Some(error) => Attempt::Ready(C::connected(Err(error))),
        })
    }
}
