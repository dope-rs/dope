use std::net::SocketAddr;

use crate::{proto::path::Peer, wire::packet::long::retry};
use dope::core::io::datagram::{GsoBatch, GsoPacket};
use o3::{
    alloc::{self, VecExt as _},
    buffer::{
        bytes::bounded::{self, Value},
        write,
    },
};

use crate::conn::output::transmit::Admission;
use crate::proto::recovery::pmtud;

pub(crate) trait Destination: Copy {
    fn select(active: &Self, selected: Option<&Peer>) -> Self;
    fn max_payload(&self) -> std::num::NonZero<u16>;
    fn overhead(&self) -> usize;
    fn prefix(&self) -> &[u8];
    fn address(&self) -> Option<SocketAddr>;
    fn admit<P>(
        &self,
        activity: &crate::conn::output::Activity,
        bytes: std::num::NonZero<usize>,
    ) -> Result<crate::conn::output::AmpSent, Admission<P>>;
}

impl Destination for Peer {
    fn select(active: &Self, selected: Option<&Peer>) -> Self {
        selected.copied().unwrap_or(*active)
    }

    fn max_payload(&self) -> std::num::NonZero<u16> {
        Peer::max_payload(*self)
    }

    fn overhead(&self) -> usize {
        Peer::overhead(*self)
    }

    fn prefix(&self) -> &[u8] {
        self.prefix()
    }

    fn address(&self) -> Option<SocketAddr> {
        Some(self.addr())
    }

    fn admit<P>(
        &self,
        activity: &crate::conn::output::Activity,
        bytes: std::num::NonZero<usize>,
    ) -> Result<crate::conn::output::AmpSent, Admission<P>> {
        dope::core::io::datagram::payload::try_extent(self.addr(), bytes, self.overhead())
            .map_err(|cause| Admission::Datagram(crate::proto::datagram::Error::Extent(cause)))?;
        crate::conn::output::transmit::packet::admit(activity, bytes, self.overhead())
    }
}

impl Destination for () {
    fn select(_: &Self, _: Option<&Peer>) -> Self {}

    fn max_payload(&self) -> std::num::NonZero<u16> {
        std::num::NonZero::<u16>::MAX
    }

    fn overhead(&self) -> usize {
        0
    }

    fn prefix(&self) -> &[u8] {
        &[]
    }

    fn address(&self) -> Option<SocketAddr> {
        None
    }

    fn admit<P>(
        &self,
        activity: &crate::conn::output::Activity,
        bytes: std::num::NonZero<usize>,
    ) -> Result<crate::conn::output::AmpSent, Admission<P>> {
        crate::conn::output::transmit::packet::admit(activity, bytes, 0)
    }
}

pub(crate) trait Sink<const RANGE: usize> {
    type Destination: Destination;
    type Packet<'a>
    where
        Self: 'a;
    type Target: write::Commit;
    const PAD: bool;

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
        destination: &Self::Destination,
        range: [usize; RANGE],
    ) where
        Self: 'storage;

    fn recycle<'storage>(packet: Self::Packet<'storage>)
    where
        Self: 'storage;
}

pub(in crate::conn) mod raw {
    #![allow(unsafe_code)]

    use super::*;

    impl<'batch> Sink<0> for GsoBatch<'batch> {
        type Packet<'a>
            = GsoPacket<'a, 'batch>
        where
            Self: 'a;
        type Target = u32;
        type Destination = Peer;
        const PAD: bool = true;

        fn reserve(
            &mut self,
            outer: u32,
            overhead: usize,
        ) -> Result<Option<Self::Packet<'_>>, Admission> {
            let outer = outer.min(pmtud::MAX_PMTU as u32);
            Ok(GsoBatch::reserve(self, outer as u16, overhead))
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

        unsafe fn publish<'storage>(
            packet: Self::Packet<'storage>,
            _destination: &Peer,
            []: [usize; 0],
        ) where
            Self: 'storage,
        {
            // SAFETY: the unchanged reservation retains the completed contiguous packet.
            unsafe { packet.publish() };
        }

        fn recycle<'storage>(packet: Self::Packet<'storage>)
        where
            Self: 'storage,
        {
            drop(packet);
        }
    }

    impl Sink<1> for Vec<retry::Suffix> {
        type Packet<'a>
            = (alloc::raw::Vacant<'a, retry::Suffix>, Value<Vec<u8>>)
        where
            Self: 'a;
        type Target = Value<Vec<u8>>;
        type Destination = ();
        const PAD: bool = false;

        fn reserve(
            &mut self,
            outer: u32,
            _overhead: usize,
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

        fn recycle<'storage>(packet: Self::Packet<'storage>)
        where
            Self: 'storage,
        {
            drop(packet);
        }
    }

    impl Sink<1> for (&mut Vec<u8>, &mut Vec<std::ops::Range<u16>>) {
        type Packet<'a>
            = (
            alloc::raw::Vacant<'a, std::ops::Range<u16>>,
            &'a mut Vec<u8>,
            u32,
        )
        where
            Self: 'a;
        type Target = u32;
        type Destination = ();
        const PAD: bool = false;

        fn reserve(
            &mut self,
            outer: u32,
            _overhead: usize,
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
                std::slice::from_raw_parts_mut(
                    bytes.spare_capacity_mut().as_mut_ptr(),
                    outer as usize,
                )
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
            // Direct output's original u16 limit has no outer prefix or overhead.
            slot.insert(start as u16..written as u16);
        }

        fn recycle<'storage>(packet: Self::Packet<'storage>)
        where
            Self: 'storage,
        {
            drop(packet);
        }
    }

    pub(in crate::conn) struct Packets<'a> {
        bytes: &'a mut [u8],
        ranges: std::slice::Iter<'a, std::ops::Range<u16>>,
    }

    impl<'a> Iterator for Packets<'a> {
        type Item = &'a mut [u8];

        fn next(&mut self) -> Option<Self::Item> {
            let range = self.ranges.next()?;
            let rest = std::mem::take(&mut self.bytes);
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

    /// The two slices are the unchanged outputs of this fill, after clearing both owners.
    pub(in crate::conn) unsafe fn packets<'a>(
        bytes: &'a mut [u8],
        ranges: &'a [std::ops::Range<u16>],
    ) -> Packets<'a> {
        Packets {
            bytes,
            ranges: ranges.iter(),
        }
    }
}
