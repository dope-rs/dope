use std::{cell, marker, mem, net, num};

use dope_sys::io::socket::{gso, msg::Flags};
use gso::{Mode, Source};
use o3::{
    buffer::{
        self,
        bytes::{
            bounded::{Overflow, Value},
            scope,
        },
        resident::Budget,
    },
    mem::Rejected,
};

use crate::{
    Backend,
    driver::result,
    io::{recv, socket, socket::msg, transfer},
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
pub type Failure<'d> = Rejected<recv::Lease<'d>, Cause>;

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

/// One retained allocation and the segment shapes admitted on it.
pub struct GsoBatch<'a> {
    bytes: &'a mut Vec<u8>,
    end: usize,
    shape: Option<GsoShape>,
    limits: GsoLimits,
    written: u32,
    capacity: u32,
}

/// The published shape of this retained batch.
#[derive(Clone, Copy)]
struct GsoShape {
    width: num::NonZero<u16>,
    packets: num::NonZero<u16>,
    sealed: bool,
}

/// An unpublished suffix and its exclusive batch-shape publication.
pub struct GsoPacket<'packet, 'batch, const READY: bool = false> {
    batch: &'packet mut GsoBatch<'batch>,
}

impl<'batch> GsoBatch<'batch> {
    pub fn new(limits: GsoLimits, bytes: &'batch mut Vec<u8>) -> Self {
        bytes.clear();
        Self {
            end: bytes.capacity(),
            bytes,
            shape: None,
            limits,
            written: 0,
            capacity: 0,
        }
    }

    pub fn packets(&self) -> usize {
        match self.shape {
            Some(shape) => usize::from(shape.packets.get()),
            None => 0,
        }
    }

    pub fn len(&self) -> usize {
        self.bytes.len()
    }

    pub fn reserve(&mut self, outer: u16, overhead: usize) -> Option<GsoPacket<'_, 'batch>> {
        if let Some(shape) = self.shape
            && (shape.sealed || usize::from(shape.packets.get()) >= self.limits.capacity().count())
        {
            return None;
        }
        let room = self.limits.max_bytes().into_raw() - self.bytes.len();
        let mut outer = usize::from(outer).min(room);
        if let Some(shape) = self.shape {
            outer = outer.min(usize::from(shape.width.get()));
        }
        let capacity = outer.min(self.end - self.bytes.len());
        if capacity <= overhead {
            return None;
        }
        self.written = 0;
        self.capacity = capacity as u32;
        Some(GsoPacket { batch: self })
    }
}

impl<'packet, 'batch> GsoPacket<'packet, 'batch> {
    pub fn capacity(&self) -> usize {
        self.batch.capacity as usize
    }

    pub fn validate(self, overhead: usize) -> Option<GsoPacket<'packet, 'batch, true>> {
        if self.batch.written as usize <= overhead {
            return None;
        }
        Some(GsoPacket { batch: self.batch })
    }
}

/// One admitted datagram allocation and its optional segmentation.
pub struct Payload<P> {
    payload: Value<P>,
    gso: Option<(GsoSegment, Segments)>,
}

/// Exact admission failure before an owner acquires a native GSO proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GsoError {
    Unavailable,
    Shape(Shape),
}

impl<P> From<Value<P>> for Payload<P> {
    fn from(payload: Value<P>) -> Self {
        Self { payload, gso: None }
    }
}

impl<P: buffer::raw::Source> Payload<P> {
    pub fn try_gso(payload: P, size: num::NonZero<u16>) -> Result<Self, Rejected<P, GsoError>> {
        let Some(limits) = GSO_LIMITS else {
            return Err(Rejected::new(payload, GsoError::Unavailable));
        };
        let payload = match Value::try_new(payload) {
            Ok(payload) => payload,
            Err(rejected) => {
                let (payload, cause) = rejected.into_parts();
                return Err(Rejected::new(
                    payload,
                    GsoError::Shape(Shape::Transfer(cause)),
                ));
            }
        };
        let bytes = transfer::Length::len(&payload);
        if bytes.is_greater(limits.bytes) {
            return Err(Rejected::new(
                payload.into_inner(),
                GsoError::Shape(Shape::Batch {
                    actual: bytes,
                    maximum: limits.bytes,
                }),
            ));
        }
        let count = bytes.into_raw().div_ceil(usize::from(size.get()));
        if count < 2 || count > limits.capacity().count() {
            return Err(Rejected::new(
                payload.into_inner(),
                GsoError::Shape(Shape::Segments {
                    actual: count,
                    minimum: 2,
                    maximum: limits.capacity().count(),
                }),
            ));
        }
        Ok(Self {
            payload,
            gso: Some((
                GsoSegment {
                    size,
                    gso: limits.gso,
                },
                Segments::from_count(count as u16),
            )),
        })
    }
}

impl<P> Payload<P> {
    pub const fn segment_size(&self) -> Option<num::NonZero<u16>> {
        match &self.gso {
            Some((segment, _)) => Some(segment.size),
            None => None,
        }
    }

    pub const fn packet_count(&self) -> num::NonZero<u16> {
        match &self.gso {
            Some((_, packets)) => packets.0.saturating_add(1),
            None => num::NonZero::<u16>::MIN,
        }
    }

    /// Converts the exact owner while retaining its admitted extent and shape.
    pub fn into_storage<T>(self) -> Payload<T>
    where
        P: buffer::raw::Convert<T>,
    {
        Payload {
            payload: self.payload.into_storage(),
            gso: self.gso,
        }
    }

    pub fn into_payload(self) -> Value<P> {
        self.payload
    }
}

impl<P: AsRef<[u8]>> AsRef<[u8]> for Payload<P> {
    fn as_ref(&self) -> &[u8] {
        self.payload.as_ref()
    }
}

impl<P: buffer::raw::Mutable> AsMut<[u8]> for Payload<P> {
    fn as_mut(&mut self) -> &mut [u8] {
        self.payload.as_mut()
    }
}

impl<P: buffer::Residency> buffer::Residency for Payload<P> {
    fn resident(&self) -> usize {
        buffer::Residency::resident(&self.payload)
    }
}

/// Exact reason a GSO segment layout could not be proven valid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Shape {
    Segments {
        actual: usize,
        minimum: usize,
        maximum: usize,
    },
    Transfer(Overflow),
    Batch {
        actual: transfer::Len,
        maximum: transfer::Len,
    },
}

impl GsoLimits {
    /// Mechanical array capacity required by the backend's fixed GSO bound.
    pub const fn capacity(self) -> Segments {
        self.segments
    }

    /// Maximum payload bytes admitted by the backend's fixed GSO bound.
    pub const fn max_bytes(self) -> transfer::Len {
        self.bytes
    }
}

pub const GSO_LIMITS: Option<GsoLimits> = match (
    <Backend as Source>::LIMITS,
    <<Backend as Source>::Mode as Mode>::CAPABILITY,
) {
    (Some((bytes, segments)), Some(capability)) => Some(GsoLimits {
        bytes: transfer::Len::prefix(bytes.into_usize(), transfer::Len::MAX),
        segments: Segments::from_count(segments.get() as u16),
        gso: capability,
    }),
    _ => None,
};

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

const _: () = {
    assert!(mem::size_of::<GsoBatch>() == 5 * mem::size_of::<usize>());
    assert!(mem::size_of::<GsoPacket<'static, 'static>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<GsoPacket<'static, 'static, true>>() == mem::size_of::<usize>());
};
const _: () = assert!(mem::size_of::<GsoLimits>() == 2 * mem::size_of::<u32>());

/// One affine socket lease from an installed routed group.
pub struct Lease<'g> {
    socket: <Backend as dope_sys::io::socket::route::Source>::Lease<'g>,
    local: &'g net::SocketAddr,
    thread: marker::PhantomData<cell::Cell<()>>,
}

impl<'g> Lease<'g> {
    pub const fn local_addr(&self) -> net::SocketAddr {
        *self.local
    }

    pub(crate) fn into_parts(
        self,
    ) -> (
        <Backend as dope_sys::io::socket::route::Source>::Lease<'g>,
        net::SocketAddr,
    ) {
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
