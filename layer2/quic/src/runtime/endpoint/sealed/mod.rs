use crate::conn::wire::packet::Destination as _;
use dope::core::io::datagram::{self, payload::Payload};
use o3::{
    alloc,
    base::Zero,
    buffer::{bytes::bounded::Value, write},
    depot::{capacity, queue::ring},
};
use std::{num::NonZero, time};
mod app;
mod gso;
pub(in crate::runtime) use gso::Gso;

use crate::{
    conn::{
        self, id,
        output::transmit,
        wire::{packet, path::local::routes},
    },
    proto::{datagram::Size, path::Peer},
    runtime::{
        Queued,
        mux::{
            self, auth,
            output::{Flight, Flush, Opening},
            router::routing::issuer,
        },
    },
    stream,
    wire::packet::long::retry,
};
use transmit::{batch, permit};

pub(crate) struct Storage {
    pub(in crate::runtime) pending: Pending,
    pub(crate) bytes_capacity: usize,
    pub(in crate::runtime) cache: Cache,
}

/// Owns each queued flight and the exact sum of its immutable packet and byte extents.
pub(in crate::runtime) struct Pending {
    pub(in crate::runtime) flights: ring::Fifo<Queued>,
    pub(in crate::runtime) packets: usize,
    pub(in crate::runtime) bytes: usize,
}

pub(in crate::runtime) struct Cache {
    pub(in crate::runtime) gso: Option<datagram::GsoLimits>,
    pub(in crate::runtime) recycled: Vec<Vec<u8>>,
}

/// Vacant queue entry coupled to its packet and byte credits until commit.
pub(crate) struct Reservation<'storage> {
    vacant: ring::raw::Vacant<'storage, Queued>,
    packets: &'storage mut usize,
    bytes: &'storage mut usize,
    cache: &'storage mut Cache,
}

impl Pending {
    fn remaining(&self) -> usize {
        self.flights.capacity().saturating_sub(self.packets)
    }

    pub(in crate::runtime) fn consume(&mut self, packets: NonZero<usize>, bytes: usize) {
        self.packets -= packets.get();
        self.bytes -= bytes;
    }

    pub(in crate::runtime) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(in crate::runtime) fn is_empty(&self) -> bool {
        self.packets == 0
    }
}

impl Iterator for Pending {
    type Item = Flight;

    fn next(&mut self) -> Option<Self::Item> {
        let outgoing = Flight(self.flights.pop_front()?);
        self.consume(outgoing.packet_count(), outgoing.byte_len());
        Some(outgoing)
    }
}

impl Reservation<'_> {
    pub(in crate::runtime) fn take_buffer(&mut self) -> Vec<u8> {
        self.cache.recycled.pop().unwrap_or_default()
    }

    pub(in crate::runtime) fn try_buffer(
        &mut self,
        required: u16,
    ) -> Result<write::raw::Grant, alloc::Error> {
        write::raw::Grant::try_new(self.take_buffer(), required).map_err(|(packet, error)| {
            self.cache.recycle(packet);
            error
        })
    }

    pub(in crate::runtime) fn recycle(self, packet: Vec<u8>) {
        self.cache.recycle(packet);
    }

    pub(in crate::runtime) fn commit(self, outgoing: Flight) -> NonZero<usize> {
        let count = outgoing.packet_count();
        let len = outgoing.byte_len();
        let packets = *self.packets + count.get();
        let bytes = *self.bytes + len;
        self.vacant.push_back(outgoing.0);
        *self.packets = packets;
        *self.bytes = bytes;
        count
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
    pub(in crate::runtime) fn flushable<'d, A, C, const DOMAIN: u8, B>(
        &self,
        table: &routes::Table<'d, A, C, DOMAIN, B>,
        previous: usize,
    ) -> Option<(usize, usize)>
    where
        A: auth::Mode<'d, DOMAIN>,
        B: stream::Recv,
    {
        let bytes = self.pending.bytes();
        if self.pending.packets >= self.pending.flights.capacity() || bytes >= self.bytes_capacity {
            return None;
        }
        let blocked = if previous == bytes {
            table.registry.flush_blocked
        } else {
            0
        };
        let count = table.entries.state()[mux::FLUSH_QUEUE].len();
        (blocked < count).then_some((count, blocked))
    }

    pub(crate) fn withdraw(&mut self, opening: Opening) {
        let pending = &mut self.pending;
        let mut scan = ring::raw::Scan::new(&mut pending.flights);
        while let Some(mut entry) = scan.front() {
            if entry.get_mut().1.opening == Some(opening) {
                let flight = Flight(entry.detach().into_inner());
                pending.packets -= flight.packet_count().get();
                pending.bytes -= flight.byte_len();
                self.cache.recycle(flight.into_storage());
            } else {
                entry.keep();
            }
        }
    }

    pub(in crate::runtime) fn flush<'d, C, T, const DOMAIN: u8, B: stream::Recv, I: Copy>(
        &mut self,
        slot: &mut routes::Slot<'d, C, DOMAIN, B, T>,
        handle: id::Handle<I, DOMAIN>,
        now: time::Instant,
        mint: impl issuer::Mint,
    ) -> Result<Flush, transmit::Error> {
        let max = NonZero::<usize>::from(NonZero::<u16>::from(if slot.flags.first_flush {
            Size::MIN
        } else {
            slot.max_packet_bytes
        }));
        let view = slot.conn.view();
        let control = view.control().has_output();
        let overhead = if control {
            slot.peer_addr
                .overhead()
                .max(view.path().address.overhead())
        } else {
            slot.peer_addr.overhead()
        };
        let outer = max.saturating_add(overhead);
        let room = self.pending.remaining();
        let space = self.bytes_capacity.saturating_sub(self.pending.bytes());
        if room == 0 || space < outer.get() {
            return Ok(Flush::Backpressure);
        }
        let (sizing, mtu) = transmit::Limits::bounded(&slot.conn, max);
        let mut gso = match (self.cache.gso, view.path().gso) {
            (Some(limits), Some(path)) if permit::is_gso_ready(&slot.conn, mtu.get()) => {
                Some((limits, path))
            }
            _ => None,
        };
        let (quota, bytes, width) = match gso {
            Some((limits, _)) => {
                let bytes = space
                    .min(FLUSH_BYTE_QUANTUM)
                    .min(limits.max_bytes().into_raw())
                    .min(Gso::wire_room(self.bytes_capacity, 1));
                (
                    limits.capacity().count(),
                    bytes,
                    mtu.saturating_add(overhead),
                )
            }
            None => (
                mux::FLUSH_PACKET_QUANTUM,
                space.min(FLUSH_BYTE_QUANTUM.max(outer.get())),
                outer,
            ),
        };
        let mut count = room
            .min(quota)
            .min(bytes / width)
            .min(conn::MAX_BATCH_PACKETS);
        if gso.is_some() && (control || bytes < outer.get() || count < 2) {
            gso = None;
            count = 1;
        }
        let opening = slot.opening(handle);
        let (sent, result) = if let Some((limits, path)) = gso {
            let mut buffer = Vec::new();
            let wire = (count * width.get()).max(outer.get());
            match self.gso(limits, &mut buffer, count, wire, 1)? {
                None => (0, Ok(())),
                Some(mut flight) => {
                    let result = batch::fill(
                        &mut slot.conn,
                        &mut flight.sink(handle, path),
                        &slot.peer_addr,
                        now,
                        count,
                        sizing,
                        mint,
                    );
                    (flight.finish(slot.peer_addr.addr(), opening), result)
                }
            }
        } else {
            let before = self.pending.packets;
            let result = batch::fill(
                &mut slot.conn,
                &mut (&mut *self, opening),
                &slot.peer_addr,
                now,
                count,
                sizing,
                mint,
            );
            (self.pending.packets - before, result)
        };
        if sent != 0 {
            slot.flags.first_flush = false;
        }
        result?;
        if sent != 0 && permit::has_pending(&slot.conn) {
            Ok(Flush::More)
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
                recycled: alloc::Global.try_vec(capacity.get())?,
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
        if packet.get() > pending.remaining() || byte.get() > limit.saturating_sub(pending.bytes) {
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

    pub(in crate::runtime) fn gso_room(
        &self,
        limits: datagram::GsoLimits,
        max: NonZero<usize>,
    ) -> usize {
        let count = limits
            .capacity()
            .count()
            .min(conn::MAX_BATCH_PACKETS)
            .min(self.pending.remaining())
            .min(self.bytes_capacity.saturating_sub(self.pending.bytes()) / max);
        let wire = (count * max.get()).min(limits.max_bytes().into_raw());
        count.saturating_sub(usize::from(
            wire > Gso::wire_room(self.bytes_capacity, count),
        ))
    }

    pub(in crate::runtime) fn gso<'a>(
        &'a mut self,
        limits: datagram::GsoLimits,
        bytes: &'a mut Vec<u8>,
        packet: usize,
        wire: usize,
        peers: usize,
    ) -> Result<Option<Gso<'a>>, transmit::Admission> {
        let wire = wire.min(limits.max_bytes().into_raw());
        let Some(mut slot) = self.reserve(packet, wire) else {
            return Ok(None);
        };
        *bytes = slot.take_buffer();
        Gso::try_new(slot, limits, bytes, wire, peers).map(Some)
    }
}

impl packet::Sink<1> for (&mut Storage, Option<Opening>) {
    type Packet<'a>
        = ((Reservation<'a>, Option<Opening>), write::raw::Grant)
    where
        Self: 'a;
    type Target = Value<Vec<u8>>;
    type Destination = Peer;
    const GSO: bool = false;

    fn reserve(
        &mut self,
        outer: u16,
        _: usize,
    ) -> Result<Option<Self::Packet<'_>>, transmit::Admission> {
        let Some(mut slot) = self.0.reserve(1, usize::from(outer)) else {
            return Ok(None);
        };
        let value = slot
            .try_buffer(outer)
            .map_err(|error| transmit::Admission::Payload {
                error,
                requested: usize::from(outer),
            })?;
        Ok(Some(((slot, self.1), value)))
    }

    fn try_publish<'storage>(
        packet: Self::Packet<'storage>,
        peer: &Peer,
        [start]: [usize; 1],
    ) -> Result<(), Zero>
    where
        Self: 'storage,
    {
        let address = peer.addr();
        let ((slot, opening), grant) = packet;
        let value = grant.into_inner();
        let payload = if start == 0 {
            Payload::from(value).left()
        } else {
            Payload::from(retry::suffix(value, start)).right().right()
        };
        slot.commit(Flight::new(address, payload, opening));
        Ok(())
    }

    fn recycle<'storage>(packet: Self::Packet<'storage>)
    where
        Self: 'storage,
    {
        let ((slot, _), grant) = packet;
        slot.recycle(grant.into_inner().into_inner());
    }
}

const FLUSH_BYTE_QUANTUM: usize = 64 << 10;
