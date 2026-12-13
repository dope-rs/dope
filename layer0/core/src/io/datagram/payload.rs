use std::{net, num::NonZero};

use o3::{
    alloc,
    base::{Either, Zero, num::bounded},
    buffer::{self, bytes::bounded::Value, write},
    mem,
};

use crate::io::{
    datagram::{GsoLimits, GsoSegment, Segments},
    transfer,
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
pub struct GsoBatch<'a, T> {
    bytes: write::raw::Batch<'a, write::raw::Entries<T>>,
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
pub struct GsoPacket<'packet, 'batch, T> {
    batch: &'packet mut GsoBatch<'batch, T>,
}

impl<'batch, T: Copy> GsoBatch<'batch, T> {
    pub fn try_footer(
        limits: GsoLimits,
        bytes: &'batch mut Vec<u8>,
        wire: usize,
        peers: u8,
    ) -> Result<Self, (alloc::Error, usize)> {
        let limit = transfer::Len::prefix(wire, limits.max_bytes());
        Ok(Self {
            bytes: write::raw::Batch::try_footer(bytes, limit.into(), peers)?,
            shape: None,
            limits,
        })
    }

    pub fn try_record(&mut self, value: T) -> Result<(), T> {
        self.bytes.try_record(value)
    }

    pub fn finish(self) -> Result<Payload<write::raw::Footer<T>>, Vec<u8>> {
        let payload = self.bytes.finish();
        let Some(shape) = self.shape else {
            return Err(payload.into_inner().into_inner());
        };
        let count = shape.packets.get();
        if count == 1 {
            Ok(Payload::from(payload))
        } else {
            let segment = GsoSegment {
                size: shape.width,
                limits: self.limits,
            };
            Ok(Payload {
                payload,
                gso: Some((segment, Segments::from_count(count))),
            })
        }
    }

    pub fn reserve(&mut self, outer: u16, overhead: usize) -> Option<GsoPacket<'_, 'batch, T>> {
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

impl<T> GsoPacket<'_, '_, T> {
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
    assert!(size_of::<GsoBatch<u8>>() <= 4 * size_of::<usize>());
    assert!(size_of::<GsoPacket<'static, 'static, u8>>() == size_of::<usize>());
};
