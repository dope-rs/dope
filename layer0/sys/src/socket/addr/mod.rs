//! native socket addresses

use crate::{kernel, socket};
use o3::proof::{outcome, range};
use std::{error, fmt, mem, net, num};

mod internet;
mod sealed;

pub use internet::Internet;
pub use sealed::storage::Storage;

/// why a bind failed
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Bind {
    Taken,
    Denied,
    /// not an address of this host
    Absent,
    /// the folder of the socket file does not exist
    Folder,
    Failed(kernel::Error),
}

impl From<kernel::Error> for Bind {
    fn from(code: kernel::Error) -> Self {
        match code {
            kernel::Error::EADDRINUSE => Self::Taken,
            kernel::Error::EACCES => Self::Denied,
            kernel::Error::EADDRNOTAVAIL => Self::Absent,
            kernel::Error::ENOENT => Self::Folder,
            _ => Self::Failed(code),
        }
    }
}

impl fmt::Display for Bind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Taken => f.write_str("somebody listens there already"),
            Self::Denied => f.write_str(
                "permission denied: a port below 1024 needs CAP_NET_BIND_SERVICE \
                 (systemd: AmbientCapabilities=), a socket's file the right to write into its folder",
            ),
            Self::Absent => f.write_str("this host has no such address"),
            Self::Folder => f.write_str("its folder is not there"),
            Self::Failed(cause) => cause.fmt(f),
        }
    }
}

impl error::Error for Bind {}

/// bytes available for a socket address
pub const CAPACITY: usize = mem::size_of::<libc::sockaddr_storage>();

const FAMILY: usize = mem::offset_of!(libc::sockaddr_storage, ss_family);

/// bytes through the family field, including the length byte where present
pub const HEADER: usize = FAMILY + mem::size_of::<libc::sa_family_t>();

fn family<const N: usize>(domain: socket::Domain) -> [u8; N] {
    const { assert!(N >= HEADER) };
    let mut bytes = [0; N];
    bytes[FAMILY..HEADER].copy_from_slice(&(domain.raw() as libc::sa_family_t).to_ne_bytes());
    bytes
}

/// how a system writes the path of a socket
pub trait Source {
    /// paths must leave room for a trailing NUL
    const NUL: bool;
}

const SIZE: usize = mem::size_of::<libc::sockaddr_un>();
const ROOM: usize = SIZE - HEADER;

/// a Unix socket address and the number of bytes it occupies
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Unix {
    align: [libc::sockaddr_un; 0],
    raw: [u8; SIZE],
    len: range::Fitted<num::NonZeroU32, range::Degree<SIZE>>,
}

impl Unix {
    pub const MAX: usize = ROOM - 1;

    pub fn native<const NUL: bool>(bytes: &[u8]) -> Result<Self, Path> {
        if NUL {
            return Self::pathname::<{ Self::MAX }>(bytes);
        }
        Self::pathname::<ROOM>(bytes)
    }

    fn pathname<const N: usize>(bytes: &[u8]) -> Result<Self, Path> {
        use o3::data::bytes::text::Clean;
        let path = range::Slice::try_new(bytes).map_err(Path::Length)?;
        match Clean::read(path.bytes()) {
            Ok(path) if path.bytes().is_empty() => return Err(Path::Empty),
            Ok(_) => {}
            Err(offset) => return Err(Path::Nul { offset }),
        }
        Ok(Self::encode::<N>(path))
    }

    fn encode<const N: usize>(value: range::Slice<'_, N>) -> Self {
        const { assert!(N == Self::MAX || N == ROOM) }
        let count = value.count();
        let length = if N == ROOM {
            use o3::proof::outcome::Crowded;
            match count.next() {
                Ok(nul) => nul.fit(),
                Err(Crowded { cap }) => cap,
            }
        } else {
            count
        };
        let len = range::Degree::<SIZE>::shift(length);
        let mut raw = family(socket::Domain::Unix);
        if FAMILY != 0 {
            raw[0] = len.fit::<u8, range::Degree<SIZE>>().get();
        }
        raw[HEADER..][..count.get()].copy_from_slice(value.bytes());
        Self {
            align: [],
            raw,
            len: len.fit(),
        }
    }

    /// borrow the address for a system call
    #[must_use]
    pub fn as_addr(&self) -> socket::Addr<'_> {
        socket::Addr::new(&self.raw, self.len)
    }
}

impl PartialEq for Unix {
    fn eq(&self, other: &Self) -> bool {
        self.len == other.len && self.raw[HEADER..] == other.raw[HEADER..]
    }
}

impl Eq for Unix {}

const _: () = {
    assert!(FAMILY == mem::offset_of!(libc::sockaddr_un, sun_family));
    assert!(HEADER == 2 && HEADER == mem::offset_of!(libc::sockaddr_un, sun_path));
    assert!(mem::size_of::<socket::Addr<'_>>() == mem::size_of::<&[u8]>());
};

/// why the address could not be decoded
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
    Family {
        family: i32,
        actual: usize,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Storage { actual, capacity } => {
                write!(f, "an address of {actual} bytes, {capacity} are the most")
            }
            Self::Header { actual, required } => {
                write!(f, "an address of {actual} bytes, {required} are the least")
            }
            Self::Address {
                family,
                actual,
                required,
            } => write!(
                f,
                "an address of family {family} in {actual} bytes, {required} are the least"
            ),
            Self::Family { family, .. } => {
                write!(f, "an address of family {family}, neither IPv4 nor IPv6")
            }
        }
    }
}

impl error::Error for Error {}

/// why a path cannot name a socket
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Path {
    Empty,
    Length(outcome::Dearth<usize, usize>),
    Nul { offset: usize },
}

impl fmt::Display for Path {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("its path is empty"),
            Self::Length(outcome::Dearth { need, spare }) => {
                write!(f, "its path has {need} letters, {spare} are allowed")
            }
            Self::Nul { offset } => write!(f, "its path has a NUL behind {offset} letters"),
        }
    }
}

impl error::Error for Path {}

const V4: usize = mem::size_of::<libc::sockaddr_in>();
const V6: usize = mem::size_of::<libc::sockaddr_in6>();

pub(super) enum Inet<'a> {
    Four(&'a [u8; V4]),
    Six(&'a [u8; V6]),
}

impl<'a> Inet<'a> {
    pub(super) fn read(bytes: &'a [u8]) -> Result<Self, Error> {
        use libc::{AF_INET, AF_INET6, sa_family_t};
        let header = bytes.first_chunk::<HEADER>().ok_or(Error::Header {
            actual: bytes.len(),
            required: HEADER,
        })?;
        let mut family = [0; mem::size_of::<sa_family_t>()];
        family.copy_from_slice(&header[FAMILY..]);
        let family = i32::from(sa_family_t::from_ne_bytes(family));
        match family {
            AF_INET => address(family, bytes).map(Self::Four),
            AF_INET6 => address(family, bytes).map(Self::Six),
            _ => Err(Error::Family {
                family,
                actual: bytes.len(),
            }),
        }
    }
}

pub(super) fn ipv4<const N: usize>(bytes: &[u8; N]) -> net::SocketAddr {
    use std::net::{Ipv4Addr, SocketAddrV4};
    const { assert!(N >= 8) }
    let port = u16::from_be_bytes([bytes[2], bytes[3]]);
    SocketAddrV4::new(Ipv4Addr::new(bytes[4], bytes[5], bytes[6], bytes[7]), port).into()
}

pub(super) fn ipv6(bytes: &[u8; V6]) -> net::SocketAddr {
    use std::net::{Ipv6Addr, SocketAddrV6};
    let [_, _, hi, lo, a, b, c, d, ip @ .., e, f, g, h] = *bytes;
    SocketAddrV6::new(
        Ipv6Addr::from_octets(ip),
        u16::from_be_bytes([hi, lo]),
        u32::from_ne_bytes([a, b, c, d]),
        u32::from_ne_bytes([e, f, g, h]),
    )
    .into()
}

fn address<const N: usize>(family: i32, body: &[u8]) -> Result<&[u8; N], Error> {
    body.first_chunk().ok_or(Error::Address {
        family,
        actual: body.len(),
        required: N,
    })
}

/// why getsockname could not supply a local address
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Local {
    Syscall(kernel::Error),
    Length { actual: usize, capacity: usize },
}

impl fmt::Display for Local {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Syscall(cause) => cause.fmt(f),
            Self::Length { actual, capacity } => {
                write!(f, "an address of {actual} bytes, {capacity} are the most")
            }
        }
    }
}

impl error::Error for Local {}
