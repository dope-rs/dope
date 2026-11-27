use std::mem;

use dope::core::io::datagram::{GsoBatch, GsoPacket};
use o3::alloc::{self, VecExt as _};

use crate::conn::{output::transmit::Destination, wire::permits};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Allocation {
    Segments {
        error: alloc::Error,
        requested: usize,
    },
    Packets {
        error: alloc::Error,
        requested: usize,
    },
    Payload {
        error: alloc::Error,
        requested: usize,
    },
}

pub(crate) trait Sink {
    type Reservation<'sink>: permits::Reservation
    where
        Self: 'sink;

    /// A segmented UDP flight requires every datagram except possibly the
    /// last to have one wire width. The packet builder can satisfy that
    /// invariant with authenticated QUIC PADDING before protection.
    const PAD_TO_CEILING: bool = false;

    fn reserve<'sink>(
        &'sink mut self,
        limit: u16,
        destination: Destination,
    ) -> Result<Option<Self::Reservation<'sink>>, Allocation>;
}

pub(crate) trait Fresh {
    fn prepare(&mut self);
}

#[derive(Default)]
pub struct Batch {
    pub(crate) buf: Vec<u8>,
    pub(crate) segs: Vec<u32>,
}

impl Batch {
    pub fn is_empty(&self) -> bool {
        self.segs.is_empty()
    }

    pub fn byte_len(&self) -> usize {
        self.buf.len()
    }

    pub fn packets(&self) -> usize {
        self.segs.len()
    }

    pub fn iter(&self) -> impl Iterator<Item = &[u8]> {
        self.segs.iter().scan(0usize, |offset, &length| {
            let start = *offset;
            let end = start.checked_add(length as usize)?;
            let packet = self.buf.get(start..end)?;
            *offset = end;
            Some(packet)
        })
    }

    /// Iterates over packet storage for in-place delivery to a receiver.
    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut [u8]> {
        let mut rest = self.buf.as_mut_slice();
        self.segs.iter().map_while(move |&length| {
            let (packet, tail) = mem::take(&mut rest).split_at_mut_checked(length as usize)?;
            rest = tail;
            Some(packet)
        })
    }
}

impl Sink for Batch {
    type Reservation<'sink> = permits::Batch<'sink>;

    fn reserve<'sink>(
        &'sink mut self,
        limit: u16,
        destination: Destination,
    ) -> Result<Option<Self::Reservation<'sink>>, Allocation> {
        self.segs
            .try_grow(1)
            .map_err(|error| Allocation::Segments {
                error,
                requested: 1,
            })?;
        let outer = outer_limit(limit, destination.overhead() as u32)?;
        Ok(Some(permits::Batch::new(self, outer)?))
    }
}

impl Fresh for Batch {
    fn prepare(&mut self) {
        self.buf.clear();
        self.segs.clear();
    }
}

impl<'batch> Sink for GsoBatch<'batch> {
    type Reservation<'sink>
        = GsoPacket<'sink, 'batch>
    where
        Self: 'sink;

    const PAD_TO_CEILING: bool = true;

    fn reserve<'sink>(
        &'sink mut self,
        max: u16,
        destination: Destination,
    ) -> Result<Option<Self::Reservation<'sink>>, Allocation> {
        let overhead = destination.overhead();
        let outer =
            outer_limit(max, overhead as u32)?.min(crate::proto::recovery::pmtud::MAX_PMTU as u32);
        Ok(GsoBatch::reserve(self, outer as u16, overhead))
    }
}

impl Sink for Vec<Vec<u8>> {
    type Reservation<'sink> = permits::Fresh<'sink>;

    fn reserve<'sink>(
        &'sink mut self,
        limit: u16,
        destination: Destination,
    ) -> Result<Option<Self::Reservation<'sink>>, Allocation> {
        self.try_grow(1).map_err(|error| Allocation::Packets {
            error,
            requested: 1,
        })?;
        let outer = outer_limit(limit, destination.overhead() as u32)?;
        Ok(Some(permits::Fresh::new(self, outer)?))
    }
}

pub(crate) fn outer_limit(limit: u16, overhead: u32) -> Result<u32, Allocation> {
    u32::from(limit)
        .checked_add(overhead)
        .ok_or(Allocation::Payload {
            error: alloc::Error::Overflow,
            requested: usize::from(limit),
        })
}
