use std::{cell, marker, mem, net, num};

use dope_sys::io::socket::{gso, msg::Flags, route};
use gso::{Mode, Source};
use o3::{
    base::num::bounded::Overflow,
    buffer::{
        bytes::{
            bounded::{self, Value},
            scope,
        },
        resident::Budget,
        storage::provided,
    },
    mem::Rejected,
};

use crate::{
    Backend,
    driver::result,
    io::{socket, socket::msg, transfer},
};

mod decoded;
mod error;
mod group;
pub mod payload;
pub mod raw;
pub mod source;

pub use decoded::Decoded;
pub use error::Error;
pub use group::Group;

/// Operating-system operation that failed while constructing a routed group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Operation {
    ReusePort,
    ProgramAttach,
    FilterAttach,
    Bind,
}

/// Exact reason a received datagram frame could not produce a packet.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cause {
    Frame {
        actual: usize,
        required: usize,
    },
    Name {
        actual: usize,
        capacity: usize,
    },
    Flags {
        actual: u32,
        payload: usize,
        stored: usize,
    },
    Payload {
        actual: usize,
        stored: usize,
    },
}

/// Exact submission, native or frame failure at the datagram receive boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ReceiveError {
    Submit(result::SubmitError),
    Socket(crate::Errno),
    Address(socket::Error),
    Rejected(Cause),
    Truncated(Cause),
}

/// Rejected receive storage together with its exact decode cause.
type Received<'d> = Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>;
type Failure<'d> = Rejected<Received<'d>, Cause>;

const _: () = assert!(mem::size_of::<Cause>() == 3 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Failure<'static>>() == 6 * mem::size_of::<usize>());

pub(crate) enum Projection<'id> {
    Packet {
        source: net::SocketAddr,
        payload: scope::Range<'id>,
    },
    Address(socket::Error),
    Rejected(Cause),
    Truncated(Cause),
}

impl<'id> Projection<'id> {
    pub(crate) const PREFIX_LEN: usize = 4 * mem::size_of::<u32>();
    pub(crate) const NAME_LEN: usize = socket::Addr::STORAGE_CAPACITY;
    pub(crate) const MIN_LEN: usize = Self::PREFIX_LEN + Self::NAME_LEN;

    pub(crate) fn parse(view: scope::View<'_, 'id>) -> Self {
        let buffer = view.as_slice();
        if buffer.len() < Self::MIN_LEN {
            return Self::Rejected(Cause::Frame {
                actual: buffer.len(),
                required: Self::MIN_LEN,
            });
        }
        let name_len = u32::from_ne_bytes([buffer[0], buffer[1], buffer[2], buffer[3]]) as usize;
        let data_len = u32::from_ne_bytes([buffer[8], buffer[9], buffer[10], buffer[11]]) as usize;
        let flags = Flags::new(u32::from_ne_bytes([
            buffer[12], buffer[13], buffer[14], buffer[15],
        ]));
        let stored = buffer.len() - Self::MIN_LEN;
        if name_len > Self::NAME_LEN {
            return Self::Truncated(Cause::Name {
                actual: name_len,
                capacity: Self::NAME_LEN,
            });
        }
        if flags.is_truncated() {
            return Self::Truncated(Cause::Flags {
                actual: flags.raw(),
                payload: data_len,
                stored,
            });
        }
        let payload = match view.try_get(Self::MIN_LEN..Self::MIN_LEN + data_len) {
            Ok(payload) => payload,
            Err(_) => {
                return Self::Rejected(Cause::Payload {
                    actual: data_len,
                    stored,
                });
            }
        };
        let name = &buffer[Self::PREFIX_LEN..Self::PREFIX_LEN + name_len];
        let source = match socket::Addr::try_parse(name) {
            Ok(source) => source,
            Err(error) => return Self::Address(error),
        };
        Self::Packet { source, payload }
    }
}

#[derive(Clone, Copy)]
pub struct GsoLimits {
    bytes: transfer::Len,
    segments: Segments,
    gso: <<Backend as Source>::Mode as Mode>::Capability,
}

/// A nonempty GSO packet count with the minimum required for segmentation.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Segments(num::NonZero<u16>);

impl Segments {
    const fn from_count(count: u16) -> Self {
        Self(num::NonZero::<u16>::MIN.saturating_add(count.saturating_sub(2)))
    }

    pub const fn count(self) -> usize {
        self.0.get().saturating_add(1) as usize
    }
}

/// Exact admission failure before an owner acquires a native GSO proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GsoError {
    Unavailable,
    Shape(Shape),
}

/// Exact reason a GSO segment layout could not be proven valid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Segments {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    Transfer(Overflow<{ bounded::MAX as u32 }>),
    Batch {
        actual: transfer::Len,
        maximum: transfer::Len,
    },
}

impl<M: Mode> GsoLimits
where
    Backend: Source<Mode = M>,
{
    const NATIVE: Option<Self> = match (<Backend as Source>::LIMITS, M::CAPABILITY) {
        (Some((bytes, segments)), Some(cap)) => Some(Self {
            bytes: transfer::Len::prefix(bytes.into_usize(), transfer::Len::MAX),
            segments: Segments::from_count(segments.get() as u16),
            gso: cap,
        }),
        _ => None,
    };

    /// Mechanical array capacity required by the backend's fixed GSO bound.
    pub const fn capacity(self) -> Segments {
        self.segments
    }

    /// Maximum payload bytes admitted by the backend's fixed GSO bound.
    pub const fn max_bytes(self) -> transfer::Len {
        self.bytes
    }
}

pub const GSO_LIMITS: Option<GsoLimits> = GsoLimits::NATIVE;

pub struct GsoSegment {
    size: num::NonZero<u16>,
    gso: <<Backend as Source>::Mode as Mode>::Capability,
}

#[repr(transparent)]
pub struct GsoControl(<Backend as Source>::Mode);

impl<M: Mode> GsoControl
where
    Backend: Source<Mode = M>,
{
    pub fn new(segment: GsoSegment) -> Self {
        let GsoSegment { size, gso } = segment;
        Self(M::control(gso, size))
    }

    pub fn into_segment(self) -> GsoSegment {
        let (gso, size) = M::release(self.0);
        GsoSegment { size, gso }
    }
}

impl GsoControl {
    pub fn attach<'a>(&'a mut self, message: &mut msg::Builder<'a>) {
        message.control(Mode::bytes(&mut self.0));
    }
}

const _: () = assert!(mem::size_of::<GsoLimits>() == 2 * mem::size_of::<u32>());

/// One affine socket lease from an installed routed group.
pub struct Lease<'g> {
    socket: <Backend as route::Source>::Lease<'g>,
    local: &'g net::SocketAddr,
    thread: marker::PhantomData<cell::Cell<()>>,
}

impl<'g> Lease<'g> {
    pub const fn local_addr(&self) -> net::SocketAddr {
        *self.local
    }

    pub(crate) fn into_parts(self) -> (<Backend as route::Source>::Lease<'g>, net::SocketAddr) {
        let local = self.local_addr();
        (self.socket, local)
    }
}

const _: () = {
    assert!(mem::size_of::<Lease<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Lease<'static>>() == mem::align_of::<usize>());
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Residency {
    capacity: Capacity,
    resident: Resident,
}

impl From<&Budget<'_>> for Residency {
    fn from(budget: &Budget<'_>) -> Self {
        Self {
            capacity: Capacity(budget.capacity()),
            resident: Resident(budget.resident()),
        }
    }
}

impl Residency {
    pub const fn capacity(self) -> Capacity {
        self.capacity
    }

    pub const fn resident(self) -> Resident {
        self.resident
    }
}

const _: () = assert!(mem::size_of::<Residency>() == 2 * mem::size_of::<usize>());

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Capacity(usize);

impl Capacity {
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }

    pub const fn into_raw(self) -> usize {
        self.0
    }
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Resident(usize);

impl Resident {
    pub const ZERO: Self = Self(0);

    pub const fn into_raw(self) -> usize {
        self.0
    }
}
