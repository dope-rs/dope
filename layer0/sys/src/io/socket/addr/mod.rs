//! Native socket addresses.

use std::{marker, mem, net, os::fd::BorrowedFd, ptr};

use libc::sa_family_t;
use o3::{
    base::{marker::ThreadBound, num::bounded},
    buffer,
};

use crate::{
    Errno,
    io::socket::{self, Domain},
    kernel::errno,
};

mod internet;
pub use internet::Internet;

/// Exact byte capacity of one native socket-address buffer.
pub const CAPACITY: usize = mem::size_of::<libc::sockaddr_storage>();

/// Exact byte length of the namespace prefix every address carries.
pub const FAMILY_BYTES: usize =
    mem::offset_of!(libc::sockaddr_storage, ss_family) + mem::size_of::<sa_family_t>();

/// A validated nonzero native socket-address length.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Socklen(bounded::raw::NonZeroU32<1, { CAPACITY as u32 }>);

impl Socklen {
    pub const fn get(self) -> usize {
        self.0.into_usize()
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

const UNIX_BYTES: usize = mem::size_of::<libc::sockaddr_un>();
const UNIX_CAPACITY: usize = UNIX_BYTES - FAMILY_BYTES;

/// One native Unix-domain socket address with its exact path length.
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Unix {
    _align: [libc::sockaddr_un; 0],
    raw: [u8; UNIX_BYTES],
    len: bounded::raw::NonZeroU32<1, { UNIX_BYTES as u32 }>,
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
        let actual = bytes.len();
        let (prefix, suffix, maximum) = match name {
            Name::Path => {
                if bytes.is_empty() {
                    return Err(PathError::Empty);
                }
                (
                    0,
                    usize::from(S::UNIX_TERMINATED || actual < UNIX_CAPACITY),
                    UNIX_CAPACITY - usize::from(S::UNIX_TERMINATED),
                )
            }
            Name::Abstract => {
                if !S::UNIX_ABSTRACT {
                    return Err(PathError::Unsupported);
                }
                (1, 0, UNIX_CAPACITY - 1)
            }
        };
        let start = FAMILY_BYTES + prefix;
        let len = bounded::raw::NonZeroU32::from_usize(start + actual + suffix)
            .ok_or(PathError::Length { actual, maximum })?;
        if prefix == 0
            && let Some(offset) = bytes.iter().position(|byte| *byte == 0)
        {
            return Err(PathError::Nul { offset });
        }
        let mut raw = [0; UNIX_BYTES];
        raw[..FAMILY_BYTES].copy_from_slice(&S::header(
            Domain::Unix,
            Socklen(len.extend::<0, { CAPACITY as u32 }>()),
        ));
        raw[start..start + actual].copy_from_slice(bytes);
        Ok(Self {
            _align: [],
            raw,
            len,
        })
    }

    /// Typed view of this address for one syscall.
    #[must_use]
    pub fn as_addr(&self) -> Addr<'_> {
        Addr::new(&self.raw, self.len)
    }
}

impl PartialEq for Unix {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.raw[FAMILY_BYTES..] == other.raw[FAMILY_BYTES..]
    }
}

impl Eq for Unix {}

/// An address length the kernel may overwrite in place.
#[derive(Clone, Copy, Debug)]
#[repr(transparent)]
pub struct Length(libc::socklen_t);

#[derive(Clone, Copy)]
#[repr(C)]
pub struct Buffer {
    _align: [libc::sockaddr_storage; 0],
    bytes: [u8; CAPACITY],
}

impl Buffer {
    const EMPTY: Self = Self {
        _align: [],
        bytes: [0; CAPACITY],
    };
}

impl AsMut<[u8]> for Buffer {
    fn as_mut(&mut self) -> &mut [u8] {
        &mut self.bytes
    }
}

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
            storage: Buffer::EMPTY,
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
        Addr::new(&self.storage.bytes, self.len.0)
    }

    /// Copies one exact native address view into a fresh buffer.
    #[must_use]
    pub fn from_addr(source: Addr<'_>) -> Self {
        let mut storage = Buffer::EMPTY;
        source.bytes.copy_to(&mut storage.bytes);
        Self {
            storage,
            len: Socklen(source.bytes.len32()),
        }
    }
}

const _: () = {
    assert!(CAPACITY <= libc::socklen_t::MAX as usize);
    assert!(mem::size_of::<Buffer>() == CAPACITY);
    assert!(mem::align_of::<Buffer>() == mem::align_of::<libc::sockaddr_storage>());
    assert!(mem::offset_of!(Buffer, bytes) == 0);
    assert!(
        mem::offset_of!(libc::sockaddr_storage, ss_family)
            == mem::offset_of!(libc::sockaddr_un, sun_family)
    );
    assert!(FAMILY_BYTES == 2 && FAMILY_BYTES == mem::offset_of!(libc::sockaddr_un, sun_path));
    assert!(mem::size_of::<Addr<'_>>() == mem::size_of::<&[u8]>());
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Peer<'p> {
    Unnamed,
    Path(&'p [u8]),
    Abstract(&'p [u8]),
}

impl Storage<Length> {
    pub fn to_std(&self) -> Result<net::SocketAddr, Error> {
        Internet::decode(split(self.observed()?)?)
    }

    fn observed(&self) -> Result<&[u8], Error> {
        let actual = self.len.0 as usize;
        self.storage.bytes.get(..actual).ok_or(Error::Storage {
            actual,
            capacity: CAPACITY,
        })
    }

    pub fn unix<S: Source>(&self) -> Result<Peer<'_>, Error> {
        use std::ffi::CStr;

        let bytes = self.observed()?;
        let actual = bytes.len();
        let (family, name) = split(bytes)?;
        if family != libc::AF_UNIX {
            return Err(Error::Unsupported { family, actual });
        }
        let max = UNIX_CAPACITY;
        let len = name.len();
        if len > max
            && !(S::UNIX_ABSTRACT && len == max + 1 && matches!(name, [1..=u8::MAX, .., 0]))
        {
            return Err(Error::Storage {
                actual,
                capacity: FAMILY_BYTES + max,
            });
        }
        Ok(match name {
            [0, bytes @ ..] if S::UNIX_ABSTRACT => Peer::Abstract(bytes),
            [] | [0, ..] => Peer::Unnamed,
            path => Peer::Path(CStr::from_bytes_until_nul(path).map_or(path, CStr::to_bytes)),
        })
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

fn field<const START: usize, const N: usize, const WIDTH: usize>(bytes: &[u8; N]) -> [u8; WIDTH] {
    const { assert!(START + WIDTH <= N) };
    let Some(field) = bytes[START..].first_chunk() else {
        unreachable!("field")
    };
    *field
}

fn split(bytes: &[u8]) -> Result<(i32, &[u8]), Error> {
    let (header, body) = bytes
        .split_first_chunk::<FAMILY_BYTES>()
        .ok_or(Error::Header {
            actual: bytes.len(),
            required: FAMILY_BYTES,
        })?;
    let family = field::<{ mem::offset_of!(libc::sockaddr_storage, ss_family) }, _, _>(header);
    Ok((sa_family_t::from_ne_bytes(family) as i32, body))
}

/// Exact native address extent borrowed from its immutable owner.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Addr<'a> {
    bytes: buffer::raw::Chunk<'a, CAPACITY>,
    _thread: ThreadBound,
}

/// Exact failure while observing one descriptor's local address.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Local<E> {
    Syscall(E),
    Length { actual: usize, capacity: usize },
}

impl<'a> Addr<'a> {
    fn new<const N: usize, const END: u32>(
        storage: &'a [u8; N],
        len: bounded::raw::NonZeroU32<1, END>,
    ) -> Self {
        Self {
            bytes: buffer::raw::Chunk::prefix(storage, len),
            _thread: ThreadBound::NEW,
        }
    }

    pub const fn as_bytes(&self) -> &'a [u8] {
        self.bytes.bytes()
    }

    pub const fn parts(self) -> (*const (), Socklen) {
        (self.as_bytes().as_ptr().cast(), Socklen(self.bytes.len32()))
    }

    pub fn into_std(self) -> Result<net::SocketAddr, Error> {
        Internet::decode(split(self.as_bytes())?)
    }

    pub fn local<S: errno::Source + ?Sized, E: From<Errno>>(
        file: BorrowedFd<'_>,
        storage: &'a mut Storage<Length>,
    ) -> Result<Self, Local<E>> {
        socket::sealed::name::<S, E, false>(file, storage).map_err(Local::Syscall)?;
        let actual = storage.len.0 as usize;
        let len = bounded::raw::NonZeroU32::<1, { CAPACITY as u32 }>::new(storage.len.0).ok_or(
            Local::Length {
                actual,
                capacity: CAPACITY,
            },
        )?;
        Ok(Self::new(&storage.storage.bytes, len))
    }

    pub fn try_bind<S: errno::Source + ?Sized, E: From<Errno>>(
        self,
        file: BorrowedFd<'_>,
    ) -> Result<(), E> {
        socket::sealed::apply::<S, E, false>(file, self)
    }

    pub fn try_connect<S: errno::Source + ?Sized, E: From<Errno>>(
        self,
        file: BorrowedFd<'_>,
    ) -> Result<(), E> {
        socket::sealed::apply::<S, E, true>(file, self)
    }
}
