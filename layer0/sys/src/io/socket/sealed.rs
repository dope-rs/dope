use std::{
    marker::PhantomData,
    mem::{MaybeUninit, size_of_val},
    os::fd::{AsRawFd, BorrowedFd, FromRawFd as _, OwnedFd},
    ptr,
};

use o3::{
    base::{marker::ThreadBound, num::bounded},
    buffer::bytes::bounded::{MAX, Value},
};

use crate::{
    Errno,
    engine::admit::Issued,
    io::socket::{addr, msg, option, record},
    kernel::{self, errno},
    memory,
};

use addr::{Addr, Socklen};

pub(super) fn open<S: errno::Source + ?Sized, E: From<Errno>>(
    domain: libc::c_int,
    kind: libc::c_int,
    protocol: libc::c_int,
) -> Result<OwnedFd, E> {
    // SAFETY: socket returns a fresh descriptor or -1 with this thread's errno.
    unsafe {
        let raw = libc::socket(domain, kind, protocol);
        let value = kernel::raw::Status::new(raw).try_value::<S, E>()?;
        Ok(OwnedFd::from_raw_fd(value.get()))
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
) -> Result<bounded::raw::U32<0, { MAX as u32 }>, E> {
    let output = output.into_inner();
    unsafe {
        let raw = libc::recv(
            file.as_raw_fd(),
            output.as_mut_ptr().cast(),
            output.len(),
            0,
        );
        Ok(kernel::raw::Status::from_count(raw)
            .try_count::<S, E>()?
            .bounded())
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

/// Native access to operations retaining caller-owned socket storage.
pub trait Source: errno::Source {
    fn try_pair(kind: libc::c_int) -> Result<(OwnedFd, OwnedFd), record::Error> {
        let mut fds = MaybeUninit::<[OwnedFd; 2]>::uninit();
        // SAFETY: OwnedFd has RawFd's representation. Zero transfers both new descriptors.
        unsafe {
            let status = libc::socketpair(libc::AF_UNIX, kind, 0, fds.as_mut_ptr().cast());
            kernel::raw::Status::new(status)
                .try_zero::<Self, Errno>()
                .map_err(record::Error::Open)?;
            Ok(fds.assume_init().into())
        }
    }

    fn accept<E: From<Errno>>(
        file: BorrowedFd<'_>,
        addr: Option<&mut addr::Storage>,
    ) -> Result<OwnedFd, E> {
        let (addr, len) = match addr {
            Some(addr) => {
                let (addr, len) = addr.prepare();
                (ptr::from_mut(addr).cast(), ptr::from_mut(len))
            }
            None => (ptr::null_mut(), ptr::null_mut()),
        };
        // SAFETY: both outputs are null or retain one exclusive full address buffer.
        unsafe {
            let raw = libc::accept(file.as_raw_fd(), addr, len);
            let value = kernel::raw::Status::new(raw).try_value::<Self, E>()?;
            Ok(OwnedFd::from_raw_fd(value.get()))
        }
    }
}

impl<T: errno::Source> Source for T {}

pub struct Pending<X: memory::buffer::Extent, B = ()> {
    payload: Payload<X>,
    borrow: PhantomData<(B, ThreadBound)>,
}

enum Payload<X: memory::buffer::Extent> {
    Bytes(*const u8, X::Length),
    Message(*const libc::msghdr),
}

impl<X: memory::buffer::Extent> Pending<X> {
    pub fn bytes(input: Value<&[u8]>) -> Pending<X, &'_ ()> {
        Pending {
            payload: Payload::Bytes(
                input.as_slice().as_ptr(),
                input.len::<{ MAX as u32 }>().into(),
            ),
            borrow: PhantomData,
        }
    }

    pub fn message(input: msg::Message<'_>) -> Pending<X, &'_ ()> {
        Pending {
            payload: Payload::Message(input.header().as_raw()),
            borrow: PhantomData,
        }
    }

    pub fn from_bytes<V, T, S>(issued: Issued<V, T, (S, Value<&[u8]>)>) -> (V, T, S, Self) {
        let (vacancy, key, (slot, bytes)) = issued.into_parts();
        (vacancy, key, slot, Self::bytes(bytes).retained())
    }

    pub fn from_message<V, T, S>(issued: Issued<V, T, (S, msg::Message<'_>)>) -> (V, T, S, Self) {
        let (vacancy, key, (slot, message)) = issued.into_parts();
        (vacancy, key, slot, Self::message(message).retained())
    }
}

impl<X: memory::buffer::Extent> Pending<X, &'_ ()> {
    fn retained(self) -> Pending<X> {
        Pending {
            payload: self.payload,
            borrow: PhantomData,
        }
    }
}

impl<X: memory::buffer::Extent, B> Pending<X, B> {
    pub fn send<S: Source, E: From<Errno>, const FLAGS: libc::c_int>(
        &self,
        file: BorrowedFd<'_>,
    ) -> Result<X::Length, E> {
        const { assert!(FLAGS & !libc::MSG_NOSIGNAL == 0) };
        let fd = file.as_raw_fd();
        unsafe {
            let raw = match self.payload {
                Payload::Bytes(ptr, len) => {
                    let len: bounded::raw::U32<0, { MAX as u32 }> = len.into();
                    libc::send(fd, ptr.cast(), len.into_usize(), FLAGS)
                }
                Payload::Message(header) => libc::sendmsg(fd, header, FLAGS),
            };
            Ok(kernel::raw::Status::from_count(raw)
                .try_count::<S, E>()?
                .bounded()
                .into())
        }
    }
}

/// A deferred request whose host retains every encoded address.
#[derive(Debug)]
pub struct Deferred<T> {
    slot: T,
    address: *const (),
    length: Socklen,
    _thread: ThreadBound,
}

impl<T: Copy> Deferred<T> {
    pub fn new(issued: Issued<(), T, Addr<'_>>) -> Self {
        let ((), slot, address) = issued.into_parts();
        Self::encoded(slot, address)
    }

    fn encoded(slot: T, address: Addr<'_>) -> Self {
        let (address, length) = address.parts();
        Self {
            slot,
            address,
            length,
            _thread: ThreadBound::NEW,
        }
    }

    pub fn slot(&self) -> T {
        self.slot
    }

    pub fn parts(self) -> (T, *const (), Socklen) {
        (self.slot, self.address, self.length)
    }

    pub fn apply<S: errno::Source + ?Sized, E: From<Errno>, const CONNECT: bool>(
        self,
        file: BorrowedFd<'_>,
    ) -> Result<(), E> {
        let fd = file.as_raw_fd();
        let target = self.address.cast();
        let len = self.length.raw();
        // SAFETY: both operations borrow the entire live address and report zero or -1 with errno.
        unsafe {
            let status = if CONNECT {
                libc::connect(fd, target, len)
            } else {
                libc::bind(fd, target, len)
            };
            kernel::raw::Status::new(status).try_zero::<S, E>()
        }
    }
}

pub(super) fn apply<S: errno::Source + ?Sized, E: From<Errno>, const CONNECT: bool>(
    file: BorrowedFd<'_>,
    address: Addr<'_>,
) -> Result<(), E> {
    Deferred::encoded((), address).apply::<S, E, CONNECT>(file)
}
