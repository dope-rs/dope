use crate::conn::wire::packet::Destination;
use crate::conn::{
    Machine,
    output::transmit::{self, Admission, batch},
};
use crate::proto::{path::Peer, recovery::pmtud};
use crate::stream;
use crate::wire::packet::long::retry;
use dope::core::io::datagram;
use o3::{
    alloc::{self, VecExt as _},
    buffer::{
        bytes::bounded::{self, Value},
        write,
    },
};
use std::{mem, ops::Range, slice, time::Instant};

pub(crate) trait Sink<const RANGE: usize> {
    type Destination: Destination;
    type Packet<'a>
    where
        Self: 'a;
    type Target: write::Commit;
    /// Segmented storage is admitted for the active destination before encoding.
    const GSO: bool;

    fn reserve(
        &mut self,
        outer: u32,
        overhead: usize,
    ) -> Result<Option<Self::Packet<'_>>, Admission>;

    /// # Safety
    /// This is the same reservation and outer extent returned by reserve.
    unsafe fn out<'a, 'storage>(
        packet: &'a mut Self::Packet<'storage>,
        outer: u32,
    ) -> write::raw::Spare<'a, 0, Self::Target>
    where
        Self: 'storage,
        Self::Target: 'a;

    /// # Safety
    /// The original writer completed crypto and packet effects in this reservation.
    unsafe fn publish<'storage>(
        packet: Self::Packet<'storage>,
        peer: &Self::Destination,
        range: [usize; RANGE],
    ) where
        Self: 'storage;

    fn recycle<'storage>(packet: Self::Packet<'storage>)
    where
        Self: 'storage,
    {
        drop(packet);
    }
}

impl<'batch> Sink<0> for datagram::raw::GsoBatch<'batch> {
    type Packet<'a>
        = datagram::raw::GsoPacket<'a, 'batch>
    where
        Self: 'a;
    type Target = u32;
    type Destination = Peer;
    const GSO: bool = true;

    fn reserve(
        &mut self,
        outer: u32,
        overhead: usize,
    ) -> Result<Option<Self::Packet<'_>>, Admission> {
        let outer = outer.min(pmtud::MAX_PMTU as u32);
        Ok(datagram::raw::GsoBatch::reserve(
            self,
            outer as u16,
            overhead,
        ))
    }

    unsafe fn out<'a, 'storage>(
        packet: &'a mut Self::Packet<'storage>,
        _outer: u32,
    ) -> write::raw::Spare<'a>
    where
        Self: 'storage,
        Self::Target: 'a,
    {
        packet.out()
    }

    unsafe fn publish<'storage>(packet: Self::Packet<'storage>, _peer: &Peer, []: [usize; 0])
    where
        Self: 'storage,
    {
        // SAFETY: the unchanged reservation retains the completed contiguous packet.
        unsafe { packet.publish() };
    }
}

impl Sink<1> for Vec<retry::Suffix> {
    type Packet<'a>
        = (alloc::raw::Vacant<'a, retry::Suffix>, Value<Vec<u8>>)
    where
        Self: 'a;
    type Target = Value<Vec<u8>>;
    type Destination = ();
    const GSO: bool = false;

    fn reserve(
        &mut self,
        outer: u32,
        _extra: usize,
    ) -> Result<Option<Self::Packet<'_>>, Admission> {
        self.try_grow(1).map_err(|error| Admission::Packets {
            error,
            requested: 1,
        })?;
        // SAFETY: successful growth admitted this slot; its exclusive loan persists.
        let slot = unsafe { alloc::raw::Vacant::new(self) };
        let bytes = Vec::try_new(outer as usize).map_err(|error| Admission::Payload {
            error,
            requested: outer as usize,
        })?;
        // SAFETY: the fresh Vec is empty and retains the admitted outer extent.
        let bytes = unsafe { Value::from_raw(bounded::raw::Input::new(bytes)) };
        Ok(Some((slot, bytes)))
    }

    unsafe fn out<'a, 'storage>(
        packet: &'a mut Self::Packet<'storage>,
        outer: u32,
    ) -> write::raw::Spare<'a, 0, Self::Target>
    where
        Self: 'storage,
        Self::Target: 'a,
    {
        // SAFETY: this is the original admitted extent and unchanged byte owner.
        unsafe { write::raw::Spare::from_vec(&mut packet.1, outer) }
    }

    unsafe fn publish<'storage>(packet: Self::Packet<'storage>, _: &(), [start]: [usize; 1])
    where
        Self: 'storage,
    {
        let (slot, bytes) = packet;
        // SAFETY: the writer completed this nonempty packet, retaining its start.
        let bytes = unsafe { retry::raw::suffix(bytes, start) }.into_inner();
        slot.insert(bytes);
    }
}

impl Sink<1> for (&mut Vec<u8>, &mut Vec<Range<u16>>) {
    type Packet<'a>
        = (alloc::raw::Vacant<'a, Range<u16>>, &'a mut Vec<u8>, u32)
    where
        Self: 'a;
    type Target = u32;
    type Destination = ();
    const GSO: bool = false;

    fn reserve(
        &mut self,
        outer: u32,
        _extra: usize,
    ) -> Result<Option<Self::Packet<'_>>, Admission> {
        self.1.try_grow(1).map_err(|error| Admission::Segments {
            error,
            requested: 1,
        })?;
        // SAFETY: the original segment Vec admitted one slot and stays borrowed.
        let slot = unsafe { alloc::raw::Vacant::new(&mut *self.1) };
        self.0
            .try_grow(outer as usize)
            .map_err(|error| Admission::Payload {
                error,
                requested: outer as usize,
            })?;
        Ok(Some((slot, &mut *self.0, 0)))
    }

    unsafe fn out<'a, 'storage>(
        packet: &'a mut Self::Packet<'storage>,
        outer: u32,
    ) -> write::raw::Spare<'a>
    where
        Self: 'storage,
        Self::Target: 'a,
    {
        let (_, bytes, written) = packet;
        // SAFETY: growth admitted this exact unpublished suffix; its owner is unchanged.
        let suffix = unsafe {
            slice::from_raw_parts_mut(bytes.spare_capacity_mut().as_mut_ptr(), outer as usize)
        };
        // SAFETY: written starts at zero and counts only this admitted u16 packet extent.
        unsafe { write::raw::Spare::from_parts(suffix, written) }
    }

    unsafe fn publish<'storage>(packet: Self::Packet<'storage>, _: &(), [start]: [usize; 1])
    where
        Self: 'storage,
    {
        let (slot, bytes, written) = packet;
        let end = bytes.len() + written as usize;
        // SAFETY: the original growth admitted end; the same writer initialized it.
        unsafe { bytes.set_len(end) };
        slot.insert(start as u16..written as u16);
    }
}

pub(in crate::conn) struct Packets<'a> {
    bytes: &'a mut [u8],
    ranges: slice::Iter<'a, Range<u16>>,
}

impl<'a> Iterator for Packets<'a> {
    type Item = &'a mut [u8];

    fn next(&mut self) -> Option<Self::Item> {
        let range = self.ranges.next()?;
        let rest = mem::take(&mut self.bytes);
        // SAFETY: each published descriptor covers one initialized, disjoint packet.
        let (packet, rest) = unsafe { rest.split_at_mut_unchecked(usize::from(range.end)) };
        self.bytes = rest;
        // SAFETY: the completed packet's original offset is before its initialized end.
        Some(unsafe { packet.get_unchecked_mut(usize::from(range.start)..) })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.ranges.size_hint()
    }
}

impl ExactSizeIterator for Packets<'_> {
    fn len(&self) -> usize {
        self.ranges.len()
    }
}

pub(in crate::conn) fn fill<'a, const DOMAIN: u8, B: stream::Recv>(
    conn: &mut Machine<'_, DOMAIN, B, 0>,
    bytes: &'a mut Vec<u8>,
    ranges: &'a mut Vec<Range<u16>>,
    now: Instant,
    packets: usize,
    maximum: usize,
) -> (Packets<'a>, Result<(), transmit::Error>) {
    bytes.clear();
    ranges.clear();
    let limits = transmit::Limits::new(conn, maximum);
    let result = batch::fill(
        conn,
        &mut (&mut *bytes, &mut *ranges),
        &(),
        now,
        packets,
        limits,
    );
    (
        Packets {
            bytes,
            ranges: ranges.iter(),
        },
        result,
    )
}
