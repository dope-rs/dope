use crate::{kernel, socket::addr};
use o3::proof::{range, region};
use std::{
    marker, net, num,
    os::fd::{self, AsRawFd as _},
};

/// the bytes of a native address: never empty, never more than `CAPACITY`
#[derive(Clone, Copy)]
pub struct Addr<'a>(&'a [u8], marker::PhantomData<region::Inborn>);

impl<'a> Addr<'a> {
    pub(in crate::socket) fn new<const N: usize>(
        storage: &'a [u8; N],
        len: range::Fitted<num::NonZeroU32, range::Degree<N>>,
    ) -> Self {
        use o3::store::slot::Ordinal as _;
        const { assert!(N <= addr::CAPACITY) }
        Self(storage.front(len.fit()), marker::PhantomData)
    }

    pub(crate) fn lent(bytes: &'a [u8]) -> Result<Self, kernel::Error> {
        if bytes.is_empty() || bytes.len() > addr::CAPACITY {
            return Err(kernel::Error::EINVAL);
        }
        Ok(Self(bytes, marker::PhantomData))
    }

    pub const fn as_bytes(&self) -> &'a [u8] {
        self.0
    }

    pub const fn parts(self) -> (*const u8, libc::socklen_t) {
        (self.0.as_ptr(), self.0.len() as libc::socklen_t)
    }

    pub fn into_std(self) -> Result<net::SocketAddr, addr::Error> {
        use crate::socket::addr::{Inet, ipv4, ipv6};
        Ok(match Inet::read(self.as_bytes())? {
            Inet::Four(v4) => ipv4(v4),
            Inet::Six(v6) => ipv6(v6),
        })
    }

    pub fn local(
        file: fd::BorrowedFd<'_>,
        storage: &'a mut addr::Storage,
    ) -> Result<Self, addr::Local> {
        use o3::proof::outcome::Diverge;
        let (address, len) = storage.prepare();
        // SAFETY: exclusive address storage with its length
        let status = unsafe {
            use libc::getsockname;
            getsockname(file.as_raw_fd(), address, len)
        };
        kernel::raw::Native::zero(status).map_err(addr::Local::Syscall)?;
        match storage.observed() {
            Ok(address) => Ok(address),
            Err(Diverge::Lesser(n) | Diverge::Above(n)) => Err(addr::Local::Length {
                actual: n as usize,
                capacity: addr::CAPACITY,
            }),
        }
    }

    /// accepts the next connection, with the peer's address if it has one
    pub fn accept(
        door: fd::BorrowedFd<'_>,
        storage: &'a mut addr::Storage,
    ) -> Result<(fd::OwnedFd, Option<Self>), kernel::Error> {
        loop {
            use crate::kernel::pending;
            use std::task::Poll;
            let (address, len) = storage.prepare();
            // SAFETY: exclusive address storage with its length, and the result is a fresh descriptor
            let child = unsafe {
                use libc::accept;
                kernel::raw::Native::owned(accept(door.as_raw_fd(), address, len))
            };
            if let Poll::Ready(child) = pending(child) {
                return Ok((child?, storage.observed().ok()));
            }
        }
    }

    pub fn bind(self, file: fd::BorrowedFd<'_>) -> Result<(), addr::Bind> {
        let (address, len) = self.parts();
        // SAFETY: the bytes of an address with their length
        let status = unsafe {
            use libc::bind;
            bind(file.as_raw_fd(), address.cast(), len)
        };
        kernel::raw::Native::zero(status).map_err(addr::Bind::from)
    }

    pub fn connect(self, file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        let (address, len) = self.parts();
        // SAFETY: the bytes of an address with their length
        kernel::raw::Native::zero(unsafe {
            use libc::connect;
            connect(file.as_raw_fd(), address.cast(), len)
        })
    }
}
