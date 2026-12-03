use std::{num::NonZero, time};

mod flight;
pub(in crate::runtime) mod gate;
pub(in crate::runtime) mod quantum;

pub use flight::Flight;

use o3::{
    alloc::{self, VecExt as _},
    depot::{capacity, queue::ring},
};

use crate::{
    conn::{self, id, output::transmit, wire::path::local::routes},
    proto::datagram::Size,
    runtime::{self, mux},
    stream,
};
use transmit::{batch, permit};

pub(in crate::runtime) enum Flush {
    Idle,
    More,
    Backpressure,
    Waiting,
}

pub(crate) struct Storage {
    pub(in crate::runtime) pending: Pending,
    pub(crate) bytes_capacity: usize,
    pub(in crate::runtime) cache: Cache,
}

/// Owns each queued flight and the exact sum of its immutable packet and byte extents.
pub(in crate::runtime) struct Pending {
    pub(in crate::runtime) flights: ring::Fifo<Flight>,
    pub(in crate::runtime) packets: usize,
    pub(in crate::runtime) bytes: usize,
}

pub(in crate::runtime) struct Cache {
    pub(in crate::runtime) gso: Option<dope::core::io::datagram::GsoLimits>,
    pub(in crate::runtime) recycled: Vec<Vec<u8>>,
}

/// Vacant queue entry coupled to its packet and byte credits until commit.
pub(crate) struct Reservation<'storage> {
    vacant: ring::Vacant<'storage, ring::Fifo<Flight>>,
    packets: &'storage mut usize,
    bytes: &'storage mut usize,
    cache: &'storage mut Cache,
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

    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.packets == 0
    }
}

impl Iterator for Pending {
    type Item = Flight;

    fn next(&mut self) -> Option<Self::Item> {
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
    pub(in crate::runtime) fn recycle(&mut self, packet: Vec<u8>) {
        if self.recycled.len() < self.recycled.capacity() {
            self.recycled.push(packet);
        }
    }
}

impl Storage {
    pub(in crate::runtime) fn can_flush<'d, A, C, const DOMAIN: u8, B>(
        &self,
        table: &routes::Table<'d, A, C, DOMAIN, B>,
        previous: usize,
    ) -> bool
    where
        A: mux::auth::Mode<'d, DOMAIN>,
        B: stream::Recv,
    {
        let bytes = self.pending.bytes();
        let blocked = if previous == bytes {
            table.flush_blocked
        } else {
            0
        };
        self.pending.len() < self.pending.capacity()
            && bytes < self.bytes_capacity
            && blocked < table.queues[mux::FLUSH_QUEUE].len()
    }

    pub(in crate::runtime) fn flush<'d, C, T, const DOMAIN: u8, B: stream::Recv, I: Copy>(
        &mut self,
        slot: &mut routes::Slot<'d, C, DOMAIN, B, T>,
        handle: id::Handle<I, DOMAIN>,
        peers: usize,
        now: time::Instant,
    ) -> Result<Flush, transmit::Error> {
        let max = NonZero::<usize>::from(NonZero::<u16>::from(if slot.flags.first_flush {
            Size::MIN
        } else {
            slot.max_packet_bytes
        }));
        let size = max.get();
        let view = slot.conn.view();
        let overhead = if view.has_output() {
            slot.peer_addr.overhead().max(view.max_overhead())
        } else {
            slot.peer_addr.overhead()
        };
        let outer = max.saturating_add(overhead);
        let mut gso = match (self.cache.gso, view.gso()) {
            (Some(limits), Some(path)) if permit::is_gso_ready(&slot.conn, size, 4) => {
                Some((limits, path))
            }
            _ => None,
        };
        let quota = match gso {
            Some((limits, _)) => {
                let max = limits.capacity().count();
                max.div_ceil(peers.saturating_add(1))
                    .max(mux::FLUSH_PACKET_QUANTUM.min(max))
                    .min(max)
            }
            None => mux::FLUSH_PACKET_QUANTUM,
        };
        let room = self
            .pending
            .capacity()
            .saturating_sub(self.pending.len())
            .min(quota);
        if room == 0 {
            return Ok(Flush::Backpressure);
        }
        let space = self.bytes_capacity.saturating_sub(self.pending.bytes());
        let chunk = match gso {
            Some((limits, _)) => mux::FLUSH_BYTE_QUANTUM.min(limits.max_bytes().into_raw()),
            None => mux::FLUSH_BYTE_QUANTUM,
        };
        let bytes = space.min(chunk.max(outer.get()));
        let mut count = room.min(bytes / outer).min(conn::MAX_BATCH_PACKETS);
        if count == 0 {
            return Ok(Flush::Backpressure);
        }
        if let Some((limits, _)) = gso {
            count = if view.has_output() {
                1
            } else {
                count.min(limits.capacity().count())
            };
            count = runtime::Gso::capacity::<false>(limits, self.bytes_capacity, outer, count);
            if count < 2 {
                gso = None;
                count = 1;
            }
        }
        let (sent, result) = if let Some((_, path)) = gso {
            let peer = slot.peer_addr;
            let mut buffer = Vec::new();
            match self.gso(&mut buffer, count, bytes, outer.get(), 1)? {
                None => (0, Ok(())),
                Some(mut flight) => {
                    let before = flight.batch.packets();
                    let mut targets = [None];
                    let result = batch::fill(
                        &mut slot.conn,
                        &mut flight.batch,
                        &peer,
                        now,
                        count,
                        size,
                        &mut targets,
                    );
                    flight.committed(handle, path, before);
                    let addr = targets[0].unwrap_or(peer.addr());
                    (flight.finish(addr), result)
                }
            }
        } else {
            let before = self.pending.len();
            let result = batch::fill(
                &mut slot.conn,
                &mut *self,
                &slot.peer_addr,
                now,
                count,
                size,
                &mut [],
            );
            (self.pending.len() - before, result)
        };
        if sent != 0 {
            slot.flags.first_flush = false;
        }
        result?;
        let more = permit::has_pending(&slot.conn);
        if more && sent != 0 {
            Ok(Flush::More)
        } else if more {
            Ok(Flush::Waiting)
        } else {
            Ok(Flush::Idle)
        }
    }

    pub(in crate::runtime) fn try_new(
        capacity: capacity::Count,
        limit: usize,
    ) -> Result<Self, alloc::Error> {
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

mod raw {
    #![allow(unsafe_code)]

    use super::{Flight, Reservation, Storage};
    use crate::conn::{output::transmit::Admission, wire::packet};
    use o3::buffer::{
        bytes::bounded::{self, Value},
        write,
    };

    impl packet::Sink<1> for Storage {
        type Packet<'a>
            = (Reservation<'a>, Value<Vec<u8>>)
        where
            Self: 'a;
        type Target = Value<Vec<u8>>;
        type Destination = crate::proto::path::Peer;
        const PAD: bool = false;

        fn reserve(
            &mut self,
            outer: u32,
            _overhead: usize,
        ) -> Result<Option<Self::Packet<'_>>, Admission> {
            let Some(mut slot) = Storage::reserve(self, 1, outer as usize) else {
                return Ok(None);
            };
            let buffer = slot
                .try_buffer(outer as usize)
                .map_err(|error| Admission::Payload {
                    error,
                    requested: outer as usize,
                })?;
            // SAFETY: this same cached Vec is empty and retains the admitted outer capacity.
            let value = Value::from_raw(unsafe { bounded::raw::Input::new(buffer) });
            Ok(Some((slot, value)))
        }

        unsafe fn out<'a, 'storage>(
            packet: &'a mut Self::Packet<'storage>,
            outer: u32,
        ) -> write::raw::Spare<'a, 0, Self::Target>
        where
            Self: 'storage,
            Self::Target: 'a,
        {
            // SAFETY: reserve admitted this unchanged Vec's same outer extent.
            unsafe { write::raw::Spare::from_vec(&mut packet.1, outer) }
        }

        unsafe fn publish<'storage>(
            packet: Self::Packet<'storage>,
            destination: &crate::proto::path::Peer,
            [start]: [usize; 1],
        ) where
            Self: 'storage,
        {
            let destination = destination.addr();
            let (slot, value) = packet;
            let outgoing = if start == 0 {
                let payload = dope::core::io::datagram::Payload::from(value);
                Flight::admitted(destination, payload)
            } else {
                // SAFETY: the same successful writer initialized the gap and complete
                // nonempty packet; start selects exactly that native source.
                let payload =
                    unsafe { crate::wire::packet::long::retry::raw::suffix(value, start) };
                Flight::suffix(destination, payload)
            };
            slot.commit(outgoing);
        }

        fn recycle<'storage>(packet: Self::Packet<'storage>)
        where
            Self: 'storage,
        {
            let (slot, value) = packet;
            slot.recycle(value.into_inner());
        }
    }
}
