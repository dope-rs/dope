use crate::Contributor;
use crate::conn::{
    Machine,
    output::{
        Activity, AmpSent,
        transmit::{self, Admission, batch, packet},
    },
};
use crate::proto::{path::Peer, recovery::pmtud};
use crate::stream;
use crate::wire::packet::long::retry;
use dope::core::io::datagram::payload::{GsoBatch, GsoPacket};
use o3::{
    alloc,
    base::Zero,
    buffer::{
        bytes::{
            bounded::{Suffix, Value},
            scope,
        },
        write,
    },
};
use std::{num::NonZero, ops::Range, time::Instant};

pub(crate) trait Destination: Sized {
    fn routed(peer: &Peer) -> Option<Self>;
    fn max_payload(&self) -> NonZero<u16>;
    fn overhead(&self) -> usize;
    fn prefix(&self) -> &[u8];
    fn admit<P>(&self, activity: &Activity, bytes: NonZero<usize>)
    -> Result<AmpSent, Admission<P>>;
}

impl Destination for () {
    fn routed(_: &Peer) -> Option<Self> {
        None
    }

    fn max_payload(&self) -> NonZero<u16> {
        NonZero::<u16>::MAX
    }

    fn overhead(&self) -> usize {
        0
    }

    fn prefix(&self) -> &[u8] {
        &[]
    }

    fn admit<P>(
        &self,
        activity: &Activity,
        bytes: NonZero<usize>,
    ) -> Result<AmpSent, Admission<P>> {
        packet::admit(activity, bytes, 0)
    }
}

pub(crate) trait PacketBuffer<T: write::Commit> {
    fn writer(&mut self, overhead: usize) -> (write::raw::Spare<'_, 0, T>, usize);
}

fn payload<T>(
    out: write::raw::Spare<'_, 0, T>,
    overhead: usize,
) -> (write::raw::Spare<'_, 0, T>, usize) {
    let room = out.remaining() - overhead;
    (out, room)
}

impl<S> PacketBuffer<Value<Vec<u8>>> for (S, write::raw::Grant) {
    fn writer(&mut self, overhead: usize) -> (write::raw::Spare<'_, 0, Value<Vec<u8>>>, usize) {
        payload(self.1.spare(), overhead)
    }
}

impl<M> PacketBuffer<u32> for GsoPacket<'_, '_, M> {
    fn writer(&mut self, overhead: usize) -> (write::raw::Spare<'_>, usize) {
        payload(self.out(), overhead)
    }
}

impl PacketBuffer<scope::Count> for scope::Segment<'_> {
    fn writer(&mut self, overhead: usize) -> (write::raw::Spare<'_, 0, scope::Count>, usize) {
        payload(self.spare(), overhead)
    }
}

pub(crate) trait Sink<const RANGE: usize> {
    type Destination: Destination;
    type Packet<'a>: PacketBuffer<Self::Target>
    where
        Self: 'a;
    type Target: scope::Publish;
    /// Segmented storage is admitted for the active destination before encoding.
    const GSO: bool;

    fn reserve(
        &mut self,
        outer: u16,
        overhead: usize,
    ) -> Result<Option<Self::Packet<'_>>, Admission>;

    fn out<'a, 'storage>(
        packet: &'a mut Self::Packet<'storage>,
        overhead: usize,
    ) -> (write::raw::Spare<'a, 0, Self::Target>, usize)
    where
        Self: 'storage,
        Self::Target: 'a,
    {
        packet.writer(overhead)
    }

    fn try_publish<'storage>(
        packet: Self::Packet<'storage>,
        peer: &Self::Destination,
        range: [usize; RANGE],
    ) -> Result<(), Zero>
    where
        Self: 'storage;

    fn try_record(&mut self) -> Result<(), Admission> {
        Ok(())
    }

    fn recycle<'storage>(packet: Self::Packet<'storage>)
    where
        Self: 'storage,
    {
        drop(packet);
    }
}

impl<'batch> Sink<0>
    for (
        &mut GsoBatch<'batch, write::raw::Entries<Contributor>>,
        Contributor,
    )
{
    type Packet<'a>
        = GsoPacket<'a, 'batch, write::raw::Entries<Contributor>>
    where
        Self: 'a;
    type Target = u32;
    type Destination = Peer;
    const GSO: bool = true;

    fn reserve(
        &mut self,
        outer: u16,
        overhead: usize,
    ) -> Result<Option<Self::Packet<'_>>, Admission> {
        let outer = outer.min(pmtud::MAX_PMTU as u16);
        Ok(self.0.reserve(outer, overhead))
    }

    fn try_publish<'storage>(
        packet: Self::Packet<'storage>,
        _peer: &Peer,
        []: [usize; 0],
    ) -> Result<(), Zero>
    where
        Self: 'storage,
    {
        packet.try_publish()?;
        Ok(())
    }

    fn try_record(&mut self) -> Result<(), Admission> {
        self.0.try_record(self.1).map_err(Admission::Contributor)
    }
}

impl Sink<1> for Vec<Suffix> {
    type Packet<'a>
        = (alloc::raw::Vacant<'a, Suffix>, write::raw::Grant)
    where
        Self: 'a;
    type Target = Value<Vec<u8>>;
    type Destination = ();
    const GSO: bool = false;

    fn reserve(
        &mut self,
        outer: u16,
        _extra: usize,
    ) -> Result<Option<Self::Packet<'_>>, Admission> {
        let slot =
            alloc::raw::Vacant::try_one::<false>(self).map_err(|error| Admission::Packets {
                error,
                requested: 1,
            })?;
        let bytes = write::raw::Grant::try_new(Vec::new(), outer).map_err(|(_bytes, error)| {
            Admission::Payload {
                error,
                requested: outer as usize,
            }
        })?;
        Ok(Some((slot, bytes)))
    }

    fn try_publish<'storage>(
        packet: Self::Packet<'storage>,
        _: &(),
        [start]: [usize; 1],
    ) -> Result<(), Zero>
    where
        Self: 'storage,
    {
        let (slot, bytes) = packet;
        slot.insert(retry::suffix(bytes.into_inner(), start).into_inner());
        Ok(())
    }
}

impl Sink<1> for scope::Segments<'_> {
    type Packet<'a>
        = scope::Segment<'a>
    where
        Self: 'a;
    type Target = scope::Count;
    type Destination = ();
    const GSO: bool = false;

    fn reserve(
        &mut self,
        outer: u16,
        _extra: usize,
    ) -> Result<Option<Self::Packet<'_>>, Admission> {
        self.try_reserve(outer)
            .map(Some)
            .map_err(|cause| match cause {
                scope::Reserve::Ranges(error) => Admission::Segments {
                    error,
                    requested: 1,
                },
                scope::Reserve::Payload(error) => Admission::Payload {
                    error,
                    requested: usize::from(outer),
                },
            })
    }

    fn try_publish<'storage>(
        packet: Self::Packet<'storage>,
        _: &(),
        _: [usize; 1],
    ) -> Result<(), Zero>
    where
        Self: 'storage,
    {
        packet.commit();
        Ok(())
    }
}

pub(in crate::conn) fn fill<'a, const DOMAIN: u8, B: stream::Recv>(
    conn: &mut Machine<'_, DOMAIN, B, 0>,
    bytes: &'a mut Vec<u8>,
    ranges: &'a mut Vec<Range<u16>>,
    now: Instant,
    packets: usize,
    maximum: usize,
) -> (scope::Iter<'a>, Result<(), transmit::Error>) {
    let mut output = scope::Segments::new(bytes, ranges);
    let limits = transmit::Limits::fixed(maximum);
    let result = batch::fill(conn, &mut output, &(), now, packets, limits, ());
    (output.into_iter(), result)
}
