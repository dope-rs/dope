use std::{mem::MaybeUninit, os::fd::BorrowedFd, ptr};

use o3::{
    base::num::bounded,
    buffer::{
        bytes::bounded::{MAX, Value},
        segments::scatter,
    },
    depot::{Bounds, array},
};

use crate::{
    Errno,
    io::socket::{self, Socket, addr},
};

pub mod source;

/// Exact message flags one receive reported for its payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Flags(u32);

impl Flags {
    pub const fn new(bits: u32) -> Self {
        Self(bits)
    }

    /// Whether the kernel truncated the received payload.
    pub const fn is_truncated(self) -> bool {
        self.0 & libc::MSG_TRUNC as u32 != 0
    }

    /// Raw reported bits, for exact diagnostics.
    pub const fn raw(self) -> u32 {
        self.0
    }
}

/// One native scatter/gather extent with the platform's Unix `iovec` layout.
///
/// Values carry no borrow by themselves; installing them in a [`Header`] and
/// freezing that header retains the bytes they point at.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Iovec(libc::iovec);

impl Iovec {
    #[must_use]
    pub const fn empty() -> Self {
        Self(libc::iovec {
            iov_base: ptr::null_mut(),
            iov_len: 0,
        })
    }

    #[must_use]
    fn from_slice(bytes: &[u8]) -> Self {
        Self(libc::iovec {
            iov_base: bytes.as_ptr().cast_mut().cast(),
            iov_len: bytes.len(),
        })
    }
}

/// One native message header over caller-owned extents.
///
/// The value is deliberately not `Copy`: a configured header is the root of a
/// raw pointer graph and is frozen through the caller's message type.
#[repr(transparent)]
pub struct Header(libc::msghdr);

impl Header {
    #[must_use]
    const fn new() -> Self {
        Self(libc::msghdr {
            msg_name: ptr::null_mut(),
            msg_namelen: 0,
            msg_iov: ptr::null_mut(),
            msg_iovlen: 0,
            msg_control: ptr::null_mut(),
            msg_controllen: 0,
            msg_flags: 0,
        })
    }

    /// Installs the exact extent list as this header's scatter/gather vector.
    fn bind(&mut self, iovecs: &[Iovec]) {
        self.0.msg_iov = if iovecs.is_empty() {
            ptr::null_mut()
        } else {
            iovecs.as_ptr().cast_mut().cast()
        };
        self.0.msg_iovlen = iovecs.len() as _;
    }

    pub(crate) const fn as_raw(&self) -> &libc::msghdr {
        &self.0
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Message<'a>(&'a Header);

const _: () = {
    assert!(size_of::<Message<'static>>() == size_of::<&Header>());
    assert!(align_of::<Message<'static>>() == align_of::<&Header>());
    assert!(size_of::<Option<Message<'static>>>() == size_of::<Message<'static>>());
};

impl<'a> Message<'a> {
    pub fn header(self) -> &'a Header {
        self.0
    }

    pub fn send<S: Socket, E: From<Errno>, const FLAGS: libc::c_int>(
        self,
        file: BorrowedFd<'_>,
    ) -> Result<bounded::raw::U32<0, { i32::MAX as u32 }>, E> {
        socket::Pending::<()>::message(self).send::<S, E, FLAGS>(file)
    }

    pub fn from_vectors<S: Socket, const N: usize>(
        header: &'a mut MaybeUninit<Header>,
        vectors: scatter::Vectors<'a, N>,
    ) -> Self {
        const { assert!(N <= S::MAX_IOVECS) };
        let header = header.write(Header::new());
        let slices = vectors.as_slices();
        if !slices.is_empty() {
            header.0.msg_iov = slices.as_ptr().cast_mut().cast();
            header.0.msg_iovlen = slices.len() as _;
        }
        Self(header)
    }

    pub fn try_prefix<S: Socket, const N: usize>(
        header: &'a mut MaybeUninit<Header>,
        vectors: &'a mut [Iovec; N],
        input: &[&'a [u8]],
    ) -> Result<Option<Self>, Bounds> {
        const { assert!(N <= S::MAX_IOVECS) };
        let count = array::Len::try_from(input.len())?;
        let vectors = count.prefix_mut(vectors);
        let mut left = MAX;
        for (vector, bytes) in vectors.iter_mut().zip(input) {
            let len = bytes.len().min(left);
            *vector = Iovec::from_slice(&bytes[..len]);
            left -= len;
        }
        if left == MAX {
            return Ok(None);
        }
        let header = header.write(Header::new());
        header.bind(vectors);
        Ok(Some(Self(header)))
    }
}

pub struct Builder<'a> {
    header: &'a mut Header,
}

impl<'a> Builder<'a> {
    pub fn new(header: &'a mut MaybeUninit<Header>) -> Self {
        Self {
            header: header.write(Header::new()),
        }
    }

    pub fn name(&mut self, addr: impl Into<addr::Addr<'a>>) {
        let (addr, len) = addr.into().parts();
        self.header.0.msg_name = addr.cast_mut().cast();
        self.header.0.msg_namelen = len.raw();
    }

    pub fn control(&mut self, control: &'a [u8]) {
        self.header.0.msg_control = control.as_ptr().cast_mut().cast();
        self.header.0.msg_controllen = control.len() as _;
    }

    #[must_use]
    pub fn finish_parts<S: Socket, const N: usize, const LIMIT: usize>(
        self,
        iovecs: &'a mut MaybeUninit<[Iovec; N]>,
        parts: [Value<&'a [u8], LIMIT>; N],
    ) -> Message<'a> {
        const { assert!(N <= S::MAX_IOVECS && N * LIMIT <= MAX) };
        self.header
            .bind(iovecs.write(parts.map(|part| Iovec::from_slice(part.as_slice()))));
        Message(self.header)
    }

    #[must_use]
    pub fn finish<T: AsRef<[u8]>>(
        self,
        iovecs: &'a mut MaybeUninit<[Iovec; 1]>,
        payload: &'a Value<T>,
    ) -> Message<'a> {
        self.header
            .bind(iovecs.write([Iovec::from_slice(payload.as_ref())]));
        Message(self.header)
    }
}
