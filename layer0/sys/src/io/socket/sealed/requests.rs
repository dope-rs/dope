use std::{
    marker::PhantomData,
    mem::MaybeUninit,
    os::fd::{AsRawFd, BorrowedFd, OwnedFd},
    ptr,
};

use o3::{
    base::marker::ThreadBound,
    buffer::bytes::bounded::{MAX, Value},
};

use crate::{
    Count, Errno,
    engine::admit::Issued,
    io::socket::{addr, msg, record},
    kernel::{self, errno},
    memory::buffer::Extent,
};
use addr::{Addr, Socklen};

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
            kernel::raw::Status::try_owned::<Self, E>(raw)
        }
    }
}

impl<T: errno::Source> Source for T {}

pub struct Pending<X: Extent, B = ()> {
    payload: Payload<X>,
    borrow: PhantomData<(B, ThreadBound)>,
}

enum Payload<X: Extent> {
    Bytes(*const u8, X::Length),
    Message(*const libc::msghdr),
}

impl<X: Extent> Pending<X> {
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

impl<X: Extent> Pending<X, &'_ ()> {
    fn retained(self) -> Pending<X> {
        Pending {
            payload: self.payload,
            borrow: PhantomData,
        }
    }
}

impl<X: Extent, B> Pending<X, B> {
    pub fn send<S: Source, E: From<Errno>, const FLAGS: libc::c_int>(
        &self,
        file: BorrowedFd<'_>,
    ) -> Result<X::Length, E> {
        const { assert!(FLAGS & !libc::MSG_NOSIGNAL == 0) };
        let fd = file.as_raw_fd();
        unsafe {
            let raw = match self.payload {
                Payload::Bytes(ptr, len) => {
                    let len: Count = len.into();
                    libc::send(fd, ptr.cast(), len.into_usize(), FLAGS)
                }
                Payload::Message(header) => libc::sendmsg(fd, header, FLAGS),
            };
            Ok(kernel::raw::Status::from_count(raw)
                .try_count::<S, E>()?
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

    pub(in crate::io::socket) fn encoded(slot: T, address: Addr<'_>) -> Self {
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
