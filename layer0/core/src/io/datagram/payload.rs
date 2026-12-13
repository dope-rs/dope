use std::{net, num::NonZero};

use dope_sys::io::socket::gso::{Mode, Source};
use o3::{
    alloc,
    base::{Either, Zero, num::bounded},
    buffer::{self, bytes::bounded::Value, write},
    mem::{self, Rejected},
};

use crate::{
    Backend,
    io::{
        datagram::{GSO_LIMITS, GsoError, GsoLimits, GsoSegment, Segments, Shape},
        transfer,
    },
};

/// Failure to represent a requested datagram payload in one backend slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Empty {
        actual: u32,
        minimum: u32,
    },
    TooLarge {
        payload: u32,
        prefix: u32,
        actual: u64,
        maximum: u32,
    },
}

/// Failure to fit one nonempty payload and its prefix in an ordinary UDP datagram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExtentError {
    Overflow {
        payload: NonZero<usize>,
        prefix: usize,
    },
    TooLarge {
        actual: NonZero<usize>,
        maximum: NonZero<u16>,
    },
}

pub const IPV4: NonZero<u16> = NonZero::<u16>::MIN.saturating_add(65_506);
pub const IPV6: NonZero<u16> = NonZero::<u16>::MIN.saturating_add(65_526);

/// Physical UDP payload bounds for the destination address.
pub trait Wire {
    fn maximum(self) -> NonZero<u16>;
    fn try_extent(
        self,
        payload: NonZero<usize>,
        prefix: usize,
    ) -> Result<NonZero<u16>, ExtentError>;
}

impl Wire for net::SocketAddr {
    fn maximum(self) -> NonZero<u16> {
        match self {
            Self::V6(address) if address.ip().to_ipv4_mapped().is_none() => IPV6,
            _ => IPV4,
        }
    }

    fn try_extent(
        self,
        payload: NonZero<usize>,
        prefix: usize,
    ) -> Result<NonZero<u16>, ExtentError> {
        let actual = payload
            .checked_add(prefix)
            .ok_or(ExtentError::Overflow { payload, prefix })?;
        let maximum = self.maximum();
        if actual.get() > usize::from(maximum.get()) {
            return Err(ExtentError::TooLarge { actual, maximum });
        }
        Ok(NonZero::<u16>::MIN.saturating_add(actual.get() as u16 - 1))
    }
}

/// Slot length that guarantees one payload byte on every backend.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Len(bounded::raw::NonZeroU32<1, { transfer::MAX_BYTES as u32 }>);

impl Len {
    /// Common ceiling: io_uring UAPI fields plus backend socket-address storage.
    const PREFIX: u32 = super::Decoded::MIN_LEN as u32;

    const LIMIT: u32 = transfer::MAX_BYTES as u32 - Self::PREFIX;

    const fn new(bytes: bounded::raw::NonZeroU32<1, { Self::LIMIT }>) -> Self {
        Self(bytes.extend::<{ Self::PREFIX }, { transfer::MAX_BYTES as u32 }>())
    }

    pub const fn fixed<const BYTES: u32>() -> Self {
        Self::new(bounded::raw::NonZeroU32::exact::<BYTES>())
    }

    pub(crate) const fn nonzero(
        self,
    ) -> bounded::raw::NonZeroU32<1, { transfer::MAX_BYTES as u32 }> {
        self.0
    }
}

impl From<NonZero<u16>> for Len {
    fn from(payload: NonZero<u16>) -> Self {
        Self::new(bounded::raw::NonZeroU32::from_u16(payload))
    }
}

impl TryFrom<u32> for Len {
    type Error = Error;

    fn try_from(payload: u32) -> Result<Self, Self::Error> {
        match bounded::raw::NonZeroU32::new(payload) {
            Some(bytes) => Ok(Self::new(bytes)),
            None if payload == 0 => Err(Error::Empty {
                actual: payload,
                minimum: 1,
            }),
            None => Err(Error::TooLarge {
                payload,
                prefix: Self::PREFIX,
                actual: Self::PREFIX as u64 + payload as u64,
                maximum: transfer::MAX_BYTES as u32,
            }),
        }
    }
}

const _: () = assert!(size_of::<Len>() == size_of::<u32>());

/// One retained allocation and the segment shapes admitted on it.
pub struct GsoBatch<'a, B = ()> {
    bytes: write::raw::Batch<'a, B>,
    shape: Option<GsoShape>,
    limits: GsoLimits,
}

/// The published shape of this retained batch.
#[derive(Clone, Copy)]
struct GsoShape {
    width: NonZero<u16>,
    packets: NonZero<u16>,
    sealed: bool,
}

/// An unpublished suffix and its exclusive batch-shape publication.
pub struct GsoPacket<'packet, 'batch, B = ()> {
    batch: &'packet mut GsoBatch<'batch, B>,
}

impl<'batch> GsoBatch<'batch> {
    pub fn new(limits: GsoLimits, bytes: &'batch mut Vec<u8>, wire: usize) -> Self {
        let limit = transfer::Len::prefix(wire, limits.max_bytes());
        Self::start(limits, write::raw::Batch::new(bytes, limit.into()))
    }

    /// Returns empty storage or the same admitted allocation for native submission.
    pub fn finish(self) -> Result<Payload<Vec<u8>>, Vec<u8>> {
        Payload::from_batch(self.bytes.finish(), self.shape, self.limits)
    }
}

impl<'batch, T: Copy> GsoBatch<'batch, write::raw::Entries<T>> {
    pub fn try_footer(
        limits: GsoLimits,
        bytes: &'batch mut Vec<u8>,
        wire: usize,
        peers: u8,
    ) -> Result<Self, (alloc::Error, usize)> {
        let limit = transfer::Len::prefix(wire, limits.max_bytes());
        let batch = write::raw::Batch::try_footer(bytes, limit.into(), peers)?;
        Ok(Self::start(limits, batch))
    }

    pub fn try_record(&mut self, value: T) -> Result<(), T> {
        self.bytes.try_record(value)
    }

    pub fn finish(self) -> Result<Payload<write::raw::Footer<T>>, Vec<u8>> {
        Payload::from_batch(self.bytes.finish(), self.shape, self.limits)
            .map_err(write::raw::Footer::into_inner)
    }
}

impl<'batch, B> GsoBatch<'batch, B> {
    fn start(limits: GsoLimits, bytes: write::raw::Batch<'batch, B>) -> Self {
        Self {
            bytes,
            shape: None,
            limits,
        }
    }

    pub fn packets(&self) -> usize {
        match self.shape {
            Some(shape) => usize::from(shape.packets.get()),
            None => 0,
        }
    }

    pub fn reserve(&mut self, outer: u16, overhead: usize) -> Option<GsoPacket<'_, 'batch, B>> {
        let outer = if let Some(shape) = self.shape {
            if shape.sealed || usize::from(shape.packets.get()) >= self.limits.capacity().count() {
                return None;
            }
            outer.min(shape.width.get())
        } else {
            outer
        };
        if self.bytes.reserve(outer) <= overhead {
            return None;
        }
        Some(GsoPacket { batch: self })
    }
}

/// One admitted datagram allocation and its optional segmentation.
pub struct Payload<P> {
    payload: Value<P>,
    gso: Option<(GsoSegment, Segments)>,
}

impl<P> From<Value<P>> for Payload<P> {
    fn from(payload: Value<P>) -> Self {
        Self { payload, gso: None }
    }
}

impl<P: buffer::raw::Source, M: Mode> Payload<P>
where
    Backend: Source<Mode = M>,
{
    pub fn try_gso(payload: P, size: NonZero<u16>) -> Result<Self, Rejected<P, GsoError>> {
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
        let maximum = limits.max_bytes();
        if bytes.is_greater(maximum) {
            return Err(Rejected::new(
                payload.into_inner(),
                GsoError::Shape(Shape::Batch {
                    actual: bytes,
                    maximum,
                }),
            ));
        }
        let count = bytes.into_raw().div_ceil(usize::from(size.get()));
        let maximum = limits.capacity().count();
        if count < 2 || count > maximum {
            return Err(Rejected::new(
                payload.into_inner(),
                GsoError::Shape(Shape::Segments {
                    actual: count,
                    minimum: 2,
                    maximum,
                }),
            ));
        }
        Ok(Self::segmented(payload, size, count as u16, limits))
    }

    fn from_batch(
        payload: Value<P>,
        shape: Option<GsoShape>,
        limits: GsoLimits,
    ) -> Result<Self, P> {
        let Some(shape) = shape else {
            return Err(payload.into_inner());
        };
        let count = shape.packets.get();
        Ok(if count == 1 {
            Self::from(payload)
        } else {
            Self::segmented(payload, shape.width, count, limits)
        })
    }

    fn segmented(payload: Value<P>, size: NonZero<u16>, count: u16, limits: GsoLimits) -> Self {
        Self {
            payload,
            gso: Some((
                GsoSegment {
                    size,
                    gso: limits.0,
                },
                Segments::from_count(count),
            )),
        }
    }
}

impl<P> Payload<P> {
    pub const fn segment_size(&self) -> Option<NonZero<u16>> {
        match &self.gso {
            Some((segment, _)) => Some(segment.size),
            None => None,
        }
    }

    pub const fn packet_count(&self) -> NonZero<u16> {
        match &self.gso {
            Some((_, packets)) => packets.0.saturating_add(1),
            None => NonZero::<u16>::MIN,
        }
    }

    pub fn into_payload(self) -> Value<P> {
        self.payload
    }

    pub fn left<R>(self) -> Payload<Either<P, R>> {
        use o3::buffer::bytes::bounded::raw::Branch as _;

        Payload {
            payload: self.payload.left(),
            gso: self.gso,
        }
    }

    pub fn right<L>(self) -> Payload<Either<L, P>> {
        use o3::buffer::bytes::bounded::raw::Branch as _;

        Payload {
            payload: self.payload.right(),
            gso: self.gso,
        }
    }

    /// Converts the exact owner while retaining its admitted extent and shape.
    pub fn into_queue<T>(self) -> (Value<T>, Option<GsoSegment>)
    where
        P: mem::raw::Convert<T>,
    {
        (self.payload.into_storage(), self.gso.unzip().0)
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

impl<B> GsoPacket<'_, '_, B> {
    pub fn capacity(&self) -> usize {
        self.batch.bytes.capacity()
    }

    pub fn out(&mut self) -> write::raw::Spare<'_> {
        self.batch.bytes.spare()
    }

    pub fn try_publish(self) -> Result<NonZero<u16>, Zero> {
        let batch = self.batch;
        let bytes = batch.bytes.try_publish()?;
        let (width, packets) = match batch.shape {
            Some(shape) => (shape.width, shape.packets.saturating_add(1)),
            None => (bytes, NonZero::<u16>::MIN),
        };
        batch.shape = Some(GsoShape {
            width,
            packets,
            sealed: bytes < width,
        });
        Ok(bytes)
    }
}

const _: () = {
    assert!(size_of::<GsoBatch>() <= 4 * size_of::<usize>());
    assert!(size_of::<GsoPacket<'static, 'static>>() == size_of::<usize>());
};
