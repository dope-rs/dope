use o3::buffer::{write, write::SpareExt as _};

use crate::conn::wire::packet;
use dope::core::io::datagram::GsoPacket;

pub(crate) trait Reservation: Sized {
    type Validated;

    fn capacity(&self) -> usize;
    fn spare(&mut self) -> write::Spare<'_>;
    fn validate(self, overhead: usize) -> Option<Self::Validated>;
    fn publish(packet: Self::Validated);
    fn rollback(self) {}
}

pub(crate) struct Batch<'sink> {
    segments: &'sink mut Vec<u32>,
    bytes: write::Staged<&'sink mut Vec<u8>, u32>,
}

pub(crate) struct Fresh<'sink> {
    sink: &'sink mut Vec<Vec<u8>>,
    packet: write::Staged<Vec<u8>, u32>,
}

pub(crate) struct ValidBatch<'sink> {
    segments: &'sink mut Vec<u32>,
    bytes: write::Staged<&'sink mut Vec<u8>, u32>,
}

pub(crate) struct ValidFresh<'sink> {
    sink: &'sink mut Vec<Vec<u8>>,
    packet: Vec<u8>,
}

impl<'sink> Batch<'sink> {
    pub(super) fn new(
        sink: &'sink mut packet::Batch,
        outer: u32,
    ) -> Result<Self, packet::Allocation> {
        let bytes = write::Staged::try_grow(&mut sink.buf, outer).map_err(|error| {
            packet::Allocation::Payload {
                error,
                requested: outer as usize,
            }
        })?;
        Ok(Self {
            segments: &mut sink.segs,
            bytes,
        })
    }
}

impl<'sink> Fresh<'sink> {
    pub(super) fn new(
        sink: &'sink mut Vec<Vec<u8>>,
        outer: u32,
    ) -> Result<Self, packet::Allocation> {
        let packet =
            write::Staged::try_with(outer).map_err(|error| packet::Allocation::Payload {
                error,
                requested: outer as usize,
            })?;
        Ok(Self { sink, packet })
    }
}

impl<'sink> Reservation for Batch<'sink> {
    type Validated = ValidBatch<'sink>;

    fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    fn spare(&mut self) -> write::Spare<'_> {
        self.bytes.spare()
    }

    fn validate(self, overhead: usize) -> Option<Self::Validated> {
        if self.bytes.len() > overhead {
            Some(ValidBatch {
                segments: self.segments,
                bytes: self.bytes,
            })
        } else {
            None
        }
    }

    #[inline(always)]
    fn publish(packet: Self::Validated) {
        let len = packet.bytes.len() as u32;
        packet.bytes.commit();
        packet.segments.push(len);
    }
}

impl<'sink> Reservation for Fresh<'sink> {
    type Validated = ValidFresh<'sink>;

    fn capacity(&self) -> usize {
        self.packet.capacity()
    }

    fn spare(&mut self) -> write::Spare<'_> {
        self.packet.spare()
    }

    fn validate(self, overhead: usize) -> Option<Self::Validated> {
        if self.packet.len() > overhead {
            Some(ValidFresh {
                sink: self.sink,
                packet: self.packet.commit(),
            })
        } else {
            None
        }
    }

    #[inline(always)]
    fn publish(packet: Self::Validated) {
        packet.sink.push(packet.packet);
    }
}

impl<'sink, 'batch> Reservation for GsoPacket<'sink, 'batch> {
    type Validated = GsoPacket<'sink, 'batch, true>;

    fn capacity(&self) -> usize {
        GsoPacket::capacity(self)
    }

    fn spare(&mut self) -> write::Spare<'_> {
        GsoPacket::out(self)
    }

    fn validate(self, overhead: usize) -> Option<Self::Validated> {
        GsoPacket::validate(self, overhead)
    }

    #[inline(always)]
    fn publish(packet: Self::Validated) {
        packet.publish();
    }
}
