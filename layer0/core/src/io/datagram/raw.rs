use std::num::NonZero;

use dope_sys::io::socket::gso::{Mode, Source};

use o3::buffer::{
    bytes::bounded::{self, Value},
    write,
};

use crate::{
    Backend,
    io::datagram::{GsoBatch, GsoPacket, GsoSegment, GsoShape, Payload, Segments},
};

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
        let bytes = std::mem::take(bytes);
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
        let remaining = (batch.capacity - batch.written) as usize;
        // SAFETY: reserve retains this vector suffix and its initialized prefix.
        // The exclusive batch loan keeps the allocation and length unchanged;
        // the disjoint count and remaining suffix together fit the native bound.
        unsafe {
            let spare = std::slice::from_raw_parts_mut(
                batch.bytes.as_mut_ptr().add(start).cast(),
                remaining,
            );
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
