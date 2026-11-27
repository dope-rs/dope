use crate::proto::path::Peer;
use o3::buffer::write;
use std::num::NonZero;

mod flight;
pub(in crate::runtime) mod gate;
pub(in crate::runtime) mod quantum;
mod queue;
mod segments;

pub use flight::Flight;
pub use queue::Queue;
pub use segments::Segments;

use o3::{
    alloc::{self, VecExt as _},
    depot::{capacity, queue::ring},
};

use crate::conn::{self, output::transmit, wire::packet};

pub(in crate::runtime) struct Storage {
    pub(in crate::runtime) pending: Pending,
    pub(in crate::runtime) bytes_capacity: usize,
    pub(super) cache: Cache,
}

/// Owns each queued flight and the exact sum of its immutable packet and byte extents.
pub(in crate::runtime) struct Pending {
    pub(in crate::runtime) flights: ring::Fifo<Flight>,
    pub(in crate::runtime) packets: usize,
    pub(in crate::runtime) bytes: usize,
}

pub(in crate::runtime) struct Cache {
    pub(super) gso: Option<dope::core::io::datagram::GsoLimits>,
    pub(super) recycled: Vec<Vec<u8>>,
}

/// Vacant queue entry coupled to its packet and byte credits until commit.
pub(in crate::runtime) struct Reservation<'storage> {
    vacant: ring::Vacant<'storage, ring::Fifo<Flight>>,
    packets: &'storage mut usize,
    bytes: &'storage mut usize,
    cache: &'storage mut Cache,
}

pub(in crate::runtime) struct Packet<'storage> {
    slot: Reservation<'storage>,
    packet: write::Staged<Vec<u8>, u32>,
    peer: Peer,
}

impl Pending {
    // Private producers construct flights within their admitted packet and byte extents.
    #[inline(always)]
    fn commit(
        vacant: ring::Vacant<'_, ring::Fifo<Flight>>,
        packets: &mut usize,
        bytes: &mut usize,
        outgoing: Flight,
    ) -> NonZero<usize> {
        let count = outgoing.packet_count();
        let len = outgoing.byte_len();
        let next_packets = *packets + count.get();
        let next_bytes = *bytes + len;
        vacant.push_back(outgoing);
        *packets = next_packets;
        *bytes = next_bytes;
        count
    }

    pub(super) fn capacity(&self) -> usize {
        self.flights.capacity()
    }

    pub(super) fn len(&self) -> usize {
        self.packets
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn is_empty(&self) -> bool {
        self.flights.is_empty()
    }

    fn pop_front(&mut self) -> Option<Flight> {
        let front = self.flights.front_entry()?;
        let packets = front.get().packet_count();
        let bytes = front.get().byte_len();
        let outgoing = front.remove();
        self.packets -= packets.get();
        self.bytes -= bytes;
        Some(outgoing)
    }
}

impl Reservation<'_> {
    fn buffer(&mut self) -> Vec<u8> {
        let mut packet = self.cache.recycled.pop().unwrap_or_default();
        packet.clear();
        packet
    }

    pub(in crate::runtime) fn try_buffer(
        &mut self,
        required: usize,
    ) -> Result<Vec<u8>, alloc::Error> {
        let mut packet = self.buffer();
        if let Err(error) = packet.try_grow(required) {
            self.cache.recycle(packet);
            return Err(error);
        }
        Ok(packet)
    }

    pub(in crate::runtime) fn recycle(self, packet: Vec<u8>) {
        self.cache.recycle(packet);
    }

    pub(in crate::runtime) fn commit(self, outgoing: Flight) -> NonZero<usize> {
        Pending::commit(self.vacant, self.packets, self.bytes, outgoing)
    }
}

impl Cache {
    fn recycle(&mut self, packet: Vec<u8>) {
        if self.recycled.len() < self.recycled.capacity() {
            self.recycled.push(packet);
        }
    }
}

impl Storage {
    pub(super) fn try_new(capacity: capacity::Count, limit: usize) -> Result<Self, alloc::Error> {
        Ok(Self {
            pending: Pending {
                flights: ring::Fifo::try_new(capacity)?,
                packets: 0,
                bytes: 0,
            },
            bytes_capacity: limit,
            cache: Cache {
                gso: None,
                recycled: Vec::try_new(capacity.get())?,
            },
        })
    }

    pub(in crate::runtime) fn reserve(
        &mut self,
        packet: usize,
        byte: usize,
    ) -> Option<Reservation<'_>> {
        let packet = NonZero::new(packet)?;
        let byte = NonZero::new(byte)?;
        let Self {
            pending,
            bytes_capacity: limit,
            cache,
        } = self;
        if packet.get() > pending.capacity() - pending.packets
            || byte.get() > limit.saturating_sub(pending.bytes)
        {
            return None;
        }
        let vacant = pending.flights.vacant()?;
        Some(Reservation {
            vacant,
            packets: &mut pending.packets,
            bytes: &mut pending.bytes,
            cache,
        })
    }

    /// Removes one flight and returns its packet and byte credits atomically.
    pub(super) fn pop_front(&mut self) -> Option<Flight> {
        self.pending.pop_front()
    }

    pub(super) fn gso_room(&self, max: NonZero<usize>) -> usize {
        let Some(limits) = self.cache.gso else {
            return 0;
        };
        let count = limits
            .capacity()
            .count()
            .min(conn::MAX_BATCH_PACKETS)
            .min(self.pending.capacity() - self.pending.len())
            .min(self.bytes_capacity.saturating_sub(self.pending.bytes()) / max);
        crate::runtime::Gso::capacity::<true>(limits, self.bytes_capacity, max, count)
    }

    pub(super) fn gso<'a>(
        &'a mut self,
        bytes: &'a mut Vec<u8>,
        packet: usize,
        byte: usize,
        outer: usize,
        participants: usize,
    ) -> Result<Option<crate::runtime::Gso<'a>>, transmit::Admission> {
        let Some(slot) = self.reserve(packet, byte) else {
            return Ok(None);
        };
        let Some(limits) = slot.cache.gso else {
            return Ok(None);
        };
        *bytes = slot.cache.recycled.pop().unwrap_or_default();
        crate::runtime::Gso::try_new(slot, limits, bytes, packet, outer, participants).map(Some)
    }
}

impl packet::Sink for Storage {
    type Reservation<'sink> = Packet<'sink>;

    #[inline(always)]
    fn reserve<'sink>(
        &'sink mut self,
        limit: u16,
        destination: transmit::Destination,
    ) -> Result<Option<Self::Reservation<'sink>>, packet::Allocation> {
        let transmit::Destination::Network(peer) = destination else {
            return Ok(None);
        };
        let outer = packet::outer_limit(limit, destination.overhead() as u32)?;
        let Some(mut slot) = Storage::reserve(self, 1, outer as usize) else {
            return Ok(None);
        };
        let packet = match write::Staged::try_from((slot.buffer(), outer)) {
            Ok(packet) => packet,
            Err(rejected) => {
                let (packet, error) = rejected.into_parts();
                slot.recycle(packet);
                return Err(packet::Allocation::Payload {
                    error,
                    requested: outer as usize,
                });
            }
        };
        Ok(Some(Packet { slot, packet, peer }))
    }
}
