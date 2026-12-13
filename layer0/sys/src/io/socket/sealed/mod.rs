use std::{
    mem::size_of_val,
    os::fd::{AsRawFd, BorrowedFd, OwnedFd},
    ptr,
};

use o3::buffer::bytes::bounded::Value;

use crate::{
    Count, Errno,
    io::socket::{addr, option},
    kernel::{self, errno},
};

use addr::Addr;
use requests::Deferred;

pub(super) mod requests;

pub(super) fn open<S: errno::Source + ?Sized, E: From<Errno>>(
    domain: libc::c_int,
    kind: libc::c_int,
    protocol: libc::c_int,
) -> Result<OwnedFd, E> {
    // SAFETY: socket returns a fresh descriptor or -1 with this thread's errno.
    unsafe {
        let raw = libc::socket(domain, kind, protocol);
        kernel::raw::Status::try_owned::<S, E>(raw)
    }
}

pub(super) fn listen<S: errno::Source + ?Sized, E: From<Errno>>(
    file: BorrowedFd<'_>,
    backlog: libc::c_int,
) -> Result<(), E> {
    // SAFETY: listen borrows the descriptor and returns zero or -1 with errno.
    unsafe { kernel::raw::Status::new(libc::listen(file.as_raw_fd(), backlog)).try_zero::<S, E>() }
}

pub(super) fn shutdown<S: errno::Source + ?Sized, E: From<Errno>>(
    file: BorrowedFd<'_>,
    how: super::How,
) -> Result<(), E> {
    // SAFETY: shutdown borrows the descriptor and returns zero or -1 with errno.
    unsafe {
        kernel::raw::Status::new(libc::shutdown(file.as_raw_fd(), how.raw())).try_zero::<S, E>()
    }
}

pub(super) fn send<'a, E: From<Errno>, const FLAGS: libc::c_int>(
    file: BorrowedFd<'_>,
    input: &'a [u8],
    address: Option<addr::Addr<'_>>,
) -> Result<&'a [u8], E> {
    const { assert!(FLAGS & !(libc::MSG_NOSIGNAL | libc::MSG_DONTWAIT) == 0) };
    let fd = file.as_raw_fd();
    let bytes = input.as_ptr().cast();
    // SAFETY: both native calls borrow this input and return a count within it or -1.
    unsafe {
        let count = match address {
            Some(address) => {
                let (target, len) = address.parts();
                libc::sendto(fd, bytes, input.len(), FLAGS, target.cast(), len.raw())
            }
            None => libc::send(fd, bytes, input.len(), FLAGS),
        };
        Ok(input.get_unchecked(..kernel::raw::Status::try_size::<E>(count)?))
    }
}

pub(super) fn recv<'a, E: From<Errno>, const FLAGS: libc::c_int>(
    file: BorrowedFd<'_>,
    output: &'a mut [u8],
    address: Option<&mut addr::Storage>,
) -> Result<&'a mut [u8], E> {
    const { assert!(FLAGS & !(libc::MSG_DONTWAIT | libc::MSG_PEEK | libc::MSG_WAITALL) == 0) };
    let fd = file.as_raw_fd();
    let bytes = output.as_mut_ptr().cast();
    // SAFETY: MSG_TRUNC is excluded. Success initializes at most this output extent.
    unsafe {
        let count = match address {
            Some(address) => {
                let (address, len) = address.prepare();
                libc::recvfrom(
                    fd,
                    bytes,
                    output.len(),
                    FLAGS,
                    ptr::from_mut(address).cast(),
                    len,
                )
            }
            None => libc::recv(fd, bytes, output.len(), FLAGS),
        };
        Ok(output.get_unchecked_mut(..kernel::raw::Status::try_size::<E>(count)?))
    }
}

pub(super) fn recv_bounded<S: errno::Source + ?Sized, E: From<Errno>>(
    file: BorrowedFd<'_>,
    output: Value<&mut [u8]>,
) -> Result<Count, E> {
    let output = output.into_inner();
    unsafe {
        let raw = libc::recv(
            file.as_raw_fd(),
            output.as_mut_ptr().cast(),
            output.len(),
            0,
        );
        kernel::raw::Status::from_count(raw).try_count::<S, E>()
    }
}

pub(super) fn get_option<S: option::Source + ?Sized, E: From<Errno>, const OPTION: libc::c_int>(
    file: BorrowedFd<'_>,
) -> Result<libc::c_int, E> {
    const {
        assert!(
            matches!(
                OPTION,
                libc::SO_TYPE
                    | libc::SO_ACCEPTCONN
                    | libc::SO_ERROR
                    | libc::SO_SNDBUF
                    | libc::SO_RCVBUF
            ) || matches!(S::NOSIGPIPE, Some(name) if name == OPTION)
        );
    }
    read_option::<S, E>(file, libc::SOL_SOCKET, OPTION)
}

pub(super) fn read_option<S: errno::Source + ?Sized, E: From<Errno>>(
    file: BorrowedFd<'_>,
    level: libc::c_int,
    name: libc::c_int,
) -> Result<libc::c_int, E> {
    let mut value = 0;
    let mut len = size_of_val(&value) as libc::socklen_t;
    // SAFETY: the admitted options write one native integer through this exclusive borrow.
    unsafe {
        kernel::raw::Status::new(libc::getsockopt(
            file.as_raw_fd(),
            level,
            name,
            ptr::from_mut(&mut value).cast(),
            &mut len,
        ))
        .try_zero::<S, E>()?;
    }
    Ok(value)
}

pub(super) fn set_option<S: errno::Source + ?Sized, E: From<Errno>, const N: usize>(
    file: BorrowedFd<'_>,
    level: libc::c_int,
    name: libc::c_int,
    value: &[libc::c_int; N],
) -> Result<(), E> {
    const {
        assert!(size_of::<[libc::c_int; N]>() <= libc::socklen_t::MAX as usize);
    }
    // SAFETY: the complete native input is initialized and remains borrowed until return.
    unsafe {
        kernel::raw::Status::new(libc::setsockopt(
            file.as_raw_fd(),
            level,
            name,
            value.as_ptr().cast(),
            size_of_val(value) as libc::socklen_t,
        ))
        .try_zero::<S, E>()
    }
}

pub(super) fn name<S: errno::Source + ?Sized, E: From<Errno>, const PEER: bool>(
    file: BorrowedFd<'_>,
    storage: &mut addr::Storage,
) -> Result<(), E> {
    let (address, len) = storage.prepare();
    let address = ptr::from_mut(address).cast();
    // SAFETY: the kernel receives the full exclusive storage and its writable length.
    // Either query returns zero or -1 with this thread's errno.
    unsafe {
        let status = if PEER {
            libc::getpeername(file.as_raw_fd(), address, len)
        } else {
            libc::getsockname(file.as_raw_fd(), address, len)
        };
        kernel::raw::Status::new(status).try_zero::<S, E>()
    }
}

pub(super) fn apply<S: errno::Source + ?Sized, E: From<Errno>, const CONNECT: bool>(
    file: BorrowedFd<'_>,
    address: Addr<'_>,
) -> Result<(), E> {
    Deferred::encoded((), address).apply::<S, E, CONNECT>(file)
}
