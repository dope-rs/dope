//! Native socket addresses.

use std::{marker, mem, net, num, os::fd::BorrowedFd, ptr};

use crate::{
    Errno,
    io::socket::{self, Domain},
    kernel,
};

mod internet;
pub use internet::Internet;

/// Exact byte capacity of one native socket-address buffer.
pub const CAPACITY: usize = mem::size_of::<libc::sockaddr_storage>();

/// Exact byte length of the namespace prefix every address carries.
pub const FAMILY_BYTES: usize =
    mem::offset_of!(libc::sockaddr_storage, ss_family) + mem::size_of::<libc::sa_family_t>();

/// A validated nonzero native socket-address length.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Socklen(num::NonZero<libc::socklen_t>);

impl Socklen {
    /// Exact length of one admitted address payload.
    pub(super) const fn of<T>() -> Self {
        const {
            assert!(
                mem::size_of::<T>() > 0 && mem::size_of::<T>() <= CAPACITY,
                "address payload does not fit sockaddr_storage",
            );
        }
        Self(
            num::NonZero::<libc::socklen_t>::MIN
                .saturating_add(mem::size_of::<T>() as libc::socklen_t - 1),
        )
    }

    /// Validates one observed length against the exact storage capacity.
    fn try_from_len(len: usize) -> Option<Self> {
        if len > CAPACITY {
            return None;
        }
        num::NonZero::new(len as libc::socklen_t).map(Self)
    }

    pub const fn get(self) -> usize {
        self.0.get() as usize
    }

    pub(crate) const fn raw(self) -> libc::socklen_t {
        self.0.get()
    }
}

/// Native encoding of the two-byte address header selected by its backend.
pub trait Source {
    /// Whether every pathname must retain a trailing NUL inside the path field.
    const UNIX_TERMINATED: bool;
    /// Whether a leading NUL selects the native abstract namespace.
    const UNIX_ABSTRACT: bool;

    fn header(domain: Domain, len: Socklen) -> [u8; 2];
}

/// One native Unix-domain socket address with its exact path length.
#[derive(Clone, Copy)]
pub struct Unix {
    raw: libc::sockaddr_un,
    len: Socklen,
}

enum Name {
    Path,
    Abstract,
}

impl Unix {
    /// Encodes one pathname, proving it fits the platform's path field.
    pub fn from_path<S: Source>(bytes: &[u8]) -> Result<Self, PathError> {
        Self::encode::<S>(bytes, Name::Path)
    }

    /// Encodes an abstract name without adding a trailing NUL to its identity.
    pub fn from_name<S: Source>(bytes: &[u8]) -> Result<Self, PathError> {
        Self::encode::<S>(bytes, Name::Abstract)
    }

    fn encode<S: Source>(bytes: &[u8], name: Name) -> Result<Self, PathError> {
        let capacity = socket::raw::UNIX_CAPACITY;
        let (prefix, suffix) = match name {
            Name::Path => {
                PathError::check(bytes, capacity - usize::from(S::UNIX_TERMINATED))?;
                (0, usize::from(bytes.len() < capacity))
            }
            Name::Abstract => {
                if !S::UNIX_ABSTRACT {
                    return Err(PathError::Unsupported);
                }
                PathError::length(bytes.len(), capacity - 1)?;
                (1, 0)
            }
        };
        let len = num::NonZero::<libc::socklen_t>::MIN.saturating_add(
            (mem::offset_of!(libc::sockaddr_un, sun_path) + prefix + bytes.len() + suffix - 1)
                as libc::socklen_t,
        );
        let len = Socklen(len);
        let raw = socket::raw::unix::<S>(bytes, prefix, len);
        Ok(Self { raw, len })
    }

    /// Typed view of this address for one syscall.
    #[must_use]
    pub fn as_addr(&self) -> Addr<'_> {
        Addr::new(&self.raw, self.len)
    }
}

impl PartialEq for Unix {
    fn eq(&self, other: &Self) -> bool {
        self.len.raw() == other.len.raw() && self.raw.sun_path == other.raw.sun_path
    }
}

impl Eq for Unix {}

/// An address length the kernel may overwrite in place.
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Length(libc::socklen_t);

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Buffer(libc::sockaddr_storage);

/// One native address buffer with its exact length.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Storage<L = Length> {
    storage: Buffer,
    len: L,
}

impl Storage<Length> {
    #[must_use]
    pub fn empty() -> Self {
        Self {
            storage: Buffer(socket::raw::empty()),
            len: Length(CAPACITY as libc::socklen_t),
        }
    }

    /// Exclusive view of the buffer and the length the kernel overwrites.
    pub fn output_mut(&mut self) -> (&mut Buffer, &mut u32) {
        (&mut self.storage, &mut self.len.0)
    }

    pub fn prepare(&mut self) -> (&mut Buffer, &mut u32) {
        self.len = Length(CAPACITY as libc::socklen_t);
        self.output_mut()
    }
}

/// Exclusive native peer address output for a synchronous accept.
pub struct Output<'a> {
    address: *mut libc::sockaddr,
    length: *mut libc::socklen_t,
    borrow: marker::PhantomData<&'a mut Storage>,
}

impl Output<'_> {
    pub const NONE: Self = Self {
        address: ptr::null_mut(),
        length: ptr::null_mut(),
        borrow: marker::PhantomData,
    };

    pub const fn into_parts(self) -> (*mut libc::sockaddr, *mut libc::socklen_t) {
        (self.address, self.length)
    }
}

impl<'a> From<&'a mut Storage> for Output<'a> {
    fn from(storage: &'a mut Storage) -> Self {
        let (address, length) = storage.prepare();
        Self {
            address: ptr::from_mut(address).cast(),
            length,
            borrow: marker::PhantomData,
        }
    }
}

impl Storage<Socklen> {
    #[must_use]
    pub fn as_addr(&self) -> Addr<'_> {
        Addr::new(&self.storage, self.len)
    }

    /// Copies one exact native address view into a fresh buffer.
    #[must_use]
    pub fn from_addr(source: Addr<'_>) -> Self {
        Self {
            storage: Buffer(socket::raw::copy(source)),
            len: source.len,
        }
    }
}

const _: () = {
    assert!(CAPACITY <= libc::socklen_t::MAX as usize);
    let fields = CAPACITY + mem::size_of::<libc::socklen_t>();
    let align = mem::align_of::<Storage<Socklen>>();
    assert!(mem::size_of::<Storage<Socklen>>() == fields.div_ceil(align) * align);
};

/// Exact native address decoding failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Storage {
        actual: usize,
        capacity: usize,
    },
    Header {
        actual: usize,
        required: usize,
    },
    Address {
        family: i32,
        actual: usize,
        required: usize,
    },
    Unsupported {
        family: i32,
        actual: usize,
    },
}

impl Storage<Socklen> {
    pub fn to_std(&self) -> Result<net::SocketAddr, Error> {
        self.as_addr().into_std()
    }
}

impl Storage<Length> {
    pub fn to_std(&self) -> Result<net::SocketAddr, Error> {
        socket::raw::observed(&self.storage, self.len.0 as usize)
    }
}

/// Exact Unix-domain name validation failure.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PathError {
    Unsupported,
    Empty,
    Length { actual: usize, maximum: usize },
    Nul { offset: usize },
}

impl PathError {
    fn check(bytes: &[u8], maximum: usize) -> Result<(), Self> {
        if bytes.is_empty() {
            return Err(Self::Empty);
        }
        Self::length(bytes.len(), maximum)?;
        if let Some(offset) = bytes.iter().position(|byte| *byte == 0) {
            return Err(Self::Nul { offset });
        }
        Ok(())
    }

    fn length(actual: usize, maximum: usize) -> Result<(), Self> {
        if actual > maximum {
            return Err(Self::Length { actual, maximum });
        }
        Ok(())
    }
}

/// Exact native address extent borrowed from its immutable owner.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Addr<'a> {
    addr: ptr::NonNull<libc::sockaddr>,
    len: Socklen,
    owner: marker::PhantomData<&'a libc::sockaddr>,
}

/// Exact failure while observing one descriptor's local address.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Local<E> {
    Syscall(E),
    Length { actual: usize, capacity: usize },
}

impl<'a> Addr<'a> {
    fn new<T>(storage: &'a T, len: Socklen) -> Self {
        Self {
            addr: ptr::NonNull::from(storage).cast(),
            len,
            owner: marker::PhantomData,
        }
    }

    pub const fn parts(self) -> (*const (), Socklen) {
        (self.addr.as_ptr().cast_const().cast(), self.len)
    }

    pub fn into_std(self) -> Result<net::SocketAddr, Error> {
        socket::raw::decoded(self)
    }

    pub fn local<S: kernel::raw::Source + ?Sized, E: From<Errno>>(
        file: BorrowedFd<'_>,
        storage: &'a mut Storage<Length>,
    ) -> Result<Self, Local<E>> {
        socket::raw::name::<S, E, false>(file, storage).map_err(Local::Syscall)?;
        let actual = storage.len.0 as usize;
        let len = Socklen::try_from_len(actual).ok_or(Local::Length {
            actual,
            capacity: CAPACITY,
        })?;
        Ok(Self::new(&storage.storage, len))
    }

    pub fn try_bind<S: kernel::raw::Source + ?Sized, E: From<Errno>>(
        self,
        file: BorrowedFd<'_>,
    ) -> Result<(), E> {
        socket::raw::apply::<S, E, false>(file, self)
    }

    pub fn try_connect<S: kernel::raw::Source + ?Sized, E: From<Errno>>(
        self,
        file: BorrowedFd<'_>,
    ) -> Result<(), E> {
        socket::raw::apply::<S, E, true>(file, self)
    }
}
