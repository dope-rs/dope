use std::{
    mem::{size_of, take},
    num::{self, NonZero},
    slice,
};

use dope_sys::io::socket::gso::{Mode, Source};
use o3::{
    buffer::{
        self,
        bytes::bounded::{self, Value},
        write,
    },
    mem::{self, Rejected},
};

use crate::{
    Backend,
    io::{
        datagram::{GSO_LIMITS, GsoError, GsoLimits, GsoSegment, Segments, Shape},
        transfer,
    },
};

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
pub struct GsoPacket<'packet, 'batch> {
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
        P: mem::raw::Convert<T>,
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

impl<P> Payload<P> {
    /// # Safety
    /// Preserve the payload extent and optional segment pairing through
    /// submission and retries; conversion must preserve backing and length.
    pub unsafe fn into_parts(self) -> (Value<P>, Option<GsoSegment>) {
        let segment = match self.gso {
            Some((segment, _)) => Some(segment),
            None => None,
        };
        (self.payload, segment)
    }
}

impl<M: Mode> GsoBatch<'_>
where
    Backend: Source<Mode = M>,
{
    /// Returns empty storage or the same admitted allocation for native submission.
    pub fn finish(self) -> Result<Payload<Vec<u8>>, Vec<u8>> {
        let Self {
            bytes,
            shape,
            limits,
            ..
        } = self;
        let bytes = take(bytes);
        let Some(shape) = shape else {
            return Err(bytes);
        };
        // SAFETY: this private owner starts empty, and only its bounded staged
        // reservations publish bytes within the retained native byte limit.
        let payload = Value::from_raw(unsafe { bounded::raw::Input::new(bytes) });
        let gso = if shape.packets.get() == 1 {
            None
        } else {
            Some((
                GsoSegment {
                    size: shape.width,
                    gso: limits.gso,
                },
                Segments::from_count(shape.packets.get()),
            ))
        };
        Ok(Payload { payload, gso })
    }
}

impl GsoPacket<'_, '_> {
    pub fn out(&mut self) -> write::raw::Spare<'_> {
        let batch = &mut *self.batch;
        let start = batch.bytes.len() + batch.written as usize;
        let room = (batch.capacity - batch.written) as usize;
        // SAFETY: reserve retains this vector suffix and its initialized prefix.
        // The exclusive batch loan keeps the allocation and length unchanged;
        // the disjoint count and remaining suffix together fit the native bound.
        unsafe {
            let spare = slice::from_raw_parts_mut(batch.bytes.as_mut_ptr().add(start).cast(), room);
            write::raw::Spare::from_parts(spare, &mut batch.written)
        }
    }
}

impl GsoPacket<'_, '_> {
    /// # Safety
    /// This reservation's writer has committed a nonempty complete packet to
    /// its original suffix; publication follows all packet validation and effects.
    pub unsafe fn publish(self) {
        let batch = self.batch;
        let bytes = batch.written as usize;
        let (width, packets) = match batch.shape {
            Some(shape) => (shape.width, shape.packets.saturating_add(1)),
            None => (
                NonZero::<u16>::MIN.saturating_add(bytes as u16 - 1),
                NonZero::<u16>::MIN,
            ),
        };
        // SAFETY: the caller completed this reservation's nonempty packet.
        // The same exclusive batch retains its initialized count and admitted bounds.
        unsafe { batch.bytes.set_len(batch.bytes.len() + bytes) };
        batch.shape = Some(GsoShape {
            width,
            packets,
            sealed: bytes < usize::from(width.get()),
        });
    }
}

const _: () = {
    assert!(size_of::<GsoBatch>() == 5 * size_of::<usize>());
    assert!(size_of::<GsoPacket<'static, 'static>>() == size_of::<usize>());
};
