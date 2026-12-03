use dope::core::io::datagram;
use o3::{
    alloc::{self, VecExt as _},
    buffer::{
        self,
        bytes::bounded::{self, Value},
        write,
    },
    depot::{capacity, queue::ring},
    mem,
};
use std::{mem::take, net::SocketAddr, num::NonZero, pin, time};

use crate::{
    conn::{
        self, id,
        output::transmit,
        wire::{packet, path::local::routes},
    },
    proto::{datagram::Size, path::Peer},
    runtime::{
        endpoint::{Payload, reactor::buffers::Entry},
        mux::{
            self, auth, handler,
            output::{Flight, Flush},
        },
    },
    stream,
    wire::packet::long::retry,
};
use transmit::{batch, permit};

/// # Safety
/// `View` retains the exact installed handler within its exclusive pinned borrow.
pub unsafe trait Control<'d, const ID: u8, B: stream::Recv = Vec<u8>>:
    handler::Handler<'d, ID, B, id::Driver<'d>>
{
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}

// SAFETY: every variant retains its exact source extent and resident owner.
unsafe impl<Q: buffer::raw::Source> buffer::raw::Source for Payload<Q> {}

// SAFETY: admission consumes the original Retry suffix and allocation together.
unsafe impl<Q> mem::raw::Convert<Payload<Q>> for retry::Suffix {
    fn into(self) -> Payload<Q> {
        Payload::Retry(self)
    }
}

// SAFETY: the pending entry retains the exact stable source through shared access.
unsafe impl<Q: buffer::raw::Source> buffer::raw::Source for Entry<Q> {}

// SAFETY: the transparent entry's original packet, visible range, residency and
// lifetime move unchanged after admission succeeds.
unsafe impl<Q> mem::raw::Convert<Payload<Q>> for Entry<Q> {
    fn into(self) -> Payload<Q> {
        Payload::Pooled(self.packet)
    }
}

// SAFETY: the Vec's source extent and resident allocation move unchanged after admission.
unsafe impl<Q> mem::raw::Convert<Payload<Q>> for Vec<u8> {
    fn into(self) -> Payload<Q> {
        Payload::Owned(self)
    }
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
    pub(in crate::runtime) gso: Option<datagram::GsoLimits>,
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
    fn capacity(&self) -> usize {
        self.flights.capacity()
    }

    fn len(&self) -> usize {
        self.packets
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
    pub(in crate::runtime) fn try_buffer(
        &mut self,
        required: usize,
    ) -> Result<Vec<u8>, alloc::Error> {
        let mut packet = self.cache.recycled.pop().unwrap_or_default();
        packet.clear();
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
        let count = outgoing.packet_count();
        let len = outgoing.byte_len();
        let packets = *self.packets + count.get();
        let bytes = *self.bytes + len;
        self.vacant.push_back(outgoing);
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
    pub(in crate::runtime) fn can_flush<'d, A, C, const DOMAIN: u8, B>(
        &self,
        table: &routes::Table<'d, A, C, DOMAIN, B>,
        previous: usize,
    ) -> bool
    where
        A: auth::Mode<'d, DOMAIN>,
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
            && blocked < table.entries.state()[mux::FLUSH_QUEUE].len()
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
            Some((limits, _)) => FLUSH_BYTE_QUANTUM.min(limits.max_bytes().into_raw()),
            None => FLUSH_BYTE_QUANTUM,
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
            count = Gso::capacity::<false>(limits, self.bytes_capacity, outer, count);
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

    pub(in crate::runtime) fn gso_room(&self, max: NonZero<usize>) -> usize {
        let Some(limits) = self.cache.gso else {
            return 0;
        };
        let count = limits
            .capacity()
            .count()
            .min(conn::MAX_BATCH_PACKETS)
            .min(self.pending.capacity() - self.pending.len())
            .min(self.bytes_capacity.saturating_sub(self.pending.bytes()) / max);
        Gso::capacity::<true>(limits, self.bytes_capacity, max, count)
    }

    pub(in crate::runtime) fn gso<'a>(
        &'a mut self,
        bytes: &'a mut Vec<u8>,
        packet: usize,
        byte: usize,
        outer: usize,
        peers: usize,
    ) -> Result<Option<Gso<'a>>, transmit::Admission> {
        let Some(slot) = self.reserve(packet, byte) else {
            return Ok(None);
        };
        let Some(limits) = slot.cache.gso else {
            return Ok(None);
        };
        *bytes = slot.cache.recycled.pop().unwrap_or_default();
        Gso::try_new(slot, limits, bytes, packet, outer, peers).map(Some)
    }
}

impl packet::Sink<1> for Storage {
    type Packet<'a>
        = (Reservation<'a>, Value<Vec<u8>>)
    where
        Self: 'a;
    type Target = Value<Vec<u8>>;
    type Destination = Peer;
    const PAD: bool = false;

    fn reserve(
        &mut self,
        outer: u32,
        _: usize,
    ) -> Result<Option<Self::Packet<'_>>, transmit::Admission> {
        let Some(mut slot) = Storage::reserve(self, 1, outer as usize) else {
            return Ok(None);
        };
        let buffer =
            slot.try_buffer(outer as usize)
                .map_err(|error| transmit::Admission::Payload {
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

    unsafe fn publish<'storage>(packet: Self::Packet<'storage>, peer: &Peer, [start]: [usize; 1])
    where
        Self: 'storage,
    {
        let address = peer.addr();
        let (slot, value) = packet;
        let outgoing = if start == 0 {
            let payload = datagram::Payload::from(value);
            Flight::admitted(address, payload)
        } else {
            // SAFETY: the same successful writer initialized the gap and complete
            // nonempty packet; start selects exactly that native source.
            let payload = unsafe { retry::raw::suffix(value, start) };
            Flight::suffix(address, payload)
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

const FLUSH_BYTE_QUANTUM: usize = 64 << 10;
const ENTRY: usize = 16;
const _: () = assert!(1 + ENTRY * conn::MAX_BATCH_PACKETS < Size::MIN.get() as usize);

pub(in crate::runtime) struct Gso<'a> {
    pub(in crate::runtime) batch: datagram::GsoBatch<'a>,
    tail: *mut u8,
    participants: u8,
    slot: Reservation<'a>,
}

impl<'a> Gso<'a> {
    fn capacity<const SHARED: bool>(
        limits: datagram::GsoLimits,
        bytes: usize,
        outer: NonZero<usize>,
        packets: usize,
    ) -> usize {
        let wire = (packets * outer.get()).min(limits.max_bytes().into_raw());
        let peers = if SHARED { packets } else { 1 };
        packets.saturating_sub(usize::from(wire + 1 + ENTRY * peers > bytes))
    }

    fn try_new(
        slot: Reservation<'a>,
        limits: datagram::GsoLimits,
        bytes: &'a mut Vec<u8>,
        packets: usize,
        outer: usize,
        peers: usize,
    ) -> Result<Self, transmit::Admission> {
        let wire = (packets * outer).min(limits.max_bytes().into_raw());
        let required = wire + 1 + ENTRY * peers;
        if bytes.capacity() < required {
            drop(take(bytes));
            *bytes = Vec::try_new(required).map_err(|error| transmit::Admission::Payload {
                error,
                requested: required,
            })?;
        }
        let tail = bytes.as_mut_ptr().wrapping_add(bytes.capacity() - 1);
        Ok(Self {
            batch: datagram::GsoBatch::new(limits, bytes),
            tail,
            participants: 0,
            slot,
        })
    }

    pub(in crate::runtime) fn committed<I: Copy, const ID: u8>(
        &mut self,
        handle: id::Handle<I, ID>,
        path: NonZero<u64>,
        before: usize,
    ) {
        if self.batch.packets() != before {
            self.participants += 1;
            // SAFETY: first reservation covers all selected contributors beyond
            // every temporary wire write; emission cannot move this allocation.
            unsafe {
                let entry = self.tail.sub(ENTRY * usize::from(self.participants));
                entry.cast::<u32>().write_unaligned(handle.position().get());
                entry
                    .add(4)
                    .cast::<u32>()
                    .write_unaligned(handle.generation());
                entry.add(8).cast::<u64>().write_unaligned(path.get());
            }
        }
    }

    pub(in crate::runtime) fn finish(self, address: SocketAddr) -> usize {
        // SAFETY: this footer belongs to the first reserved, still-owned Vec.
        unsafe { self.tail.write(self.participants) };
        let payload = match self.batch.finish() {
            Err(bytes) => {
                self.slot.recycle(bytes);
                return 0;
            }
            Ok(payload) => payload,
        };
        self.slot.commit(Flight::admitted(address, payload)).get()
    }
}

pub(in crate::runtime) fn participants(
    bytes: &mut Vec<u8>,
) -> impl Iterator<Item = (NonZero<u32>, u32, NonZero<u64>)> + '_ {
    let end = bytes.as_mut_ptr().wrapping_add(bytes.capacity() - 1);
    // SAFETY: the private endpoint admits GSO only through Gso::finish;
    // native settlement returns that unchanged allocation and initialized footer.
    let count = unsafe { end.read() };
    (1..=count).map(move |index| unsafe {
        let entry = end.sub(ENTRY * usize::from(index));
        (
            NonZero::new_unchecked(entry.cast::<u32>().read_unaligned()),
            entry.add(4).cast::<u32>().read_unaligned(),
            NonZero::new_unchecked(entry.add(8).cast::<u64>().read_unaligned()),
        )
    })
}
