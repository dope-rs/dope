use crate::proto::path::Peer;
use std::{num, pin};

use crate::runtime::endpoint;
use dope::core::driver::route;
use dope::manifold::network::datagram::{self, send::owners};

use crate::wire::packet::long::retry;
use dope::core::io::datagram::Payload;
use o3::base::marker::ThreadBound;
use o3::buffer::{self, bytes::bounded::Value, storage};

use crate::runtime::mux::output;

/// One nonempty allocation crossing the mux-to-proto ownership boundary.
#[repr(transparent)]
pub struct Flight(Kind, ThreadBound);

pub(in crate::runtime) enum Kind {
    Suffix(Peer, retry::Suffix),
    Admitted(Peer, Payload<Vec<u8>>),
}

impl Flight {
    pub(in crate::runtime) fn plain(
        addr: Peer,
        payload: Value<storage::NonEmpty<Vec<u8>>>,
    ) -> Self {
        Self(
            Kind::Admitted(addr, Payload::from(payload.into_storage())),
            ThreadBound::NEW,
        )
    }

    pub(in crate::runtime) fn suffix(addr: Peer, payload: retry::Suffix) -> Self {
        Self(Kind::Suffix(addr, payload), ThreadBound::NEW)
    }

    pub(in crate::runtime) fn send<'d, const ID: u8, B>(
        self,
        mut socket: pin::Pin<&mut datagram::Socket<'d, route::KeyTag<ID>, endpoint::Payload<B>>>,
    ) -> Result<owners::Queued<'d, route::KeyTag<ID>>, (Self, datagram::RejectCause)>
    where
        B: buffer::Residency + buffer::raw::Source,
    {
        let (addr, value) = match self.0 {
            Kind::Suffix(addr, value) => {
                return socket
                    .as_mut()
                    .queue_pooled(value, addr.addr())
                    .map_err(|rejected| {
                        let (value, cause) = rejected.into_parts();
                        (Self::suffix(addr, value), cause)
                    });
            }
            Kind::Admitted(addr, value) => (addr, value),
        };
        socket
            .as_mut()
            .queue_payload(value, addr.addr())
            .map_err(|rejected| {
                let (value, cause) = rejected.into_parts();
                (Self(Kind::Admitted(addr, value), ThreadBound::NEW), cause)
            })
    }

    pub fn addr(&self) -> std::net::SocketAddr {
        match self.0 {
            Kind::Suffix(addr, _) | Kind::Admitted(addr, _) => addr.addr(),
        }
    }

    pub fn payload(&self) -> &[u8] {
        match &self.0 {
            Kind::Suffix(_, payload) => payload.as_ref(),
            Kind::Admitted(_, payload) => payload.as_ref(),
        }
    }

    pub fn payload_mut(&mut self) -> &mut [u8] {
        match &mut self.0 {
            Kind::Suffix(_, payload) => payload.as_mut(),
            Kind::Admitted(_, payload) => payload.as_mut(),
        }
    }

    /// Iterates over the exact UDP datagrams carried by this allocation.
    pub fn segments_mut(&mut self) -> output::Segments<'_> {
        match &mut self.0 {
            Kind::Suffix(_, payload) => output::Segments::one(payload.as_mut()),
            Kind::Admitted(_, payload) => match payload.segment_size() {
                Some(size) => output::Segments::batch(payload.as_mut(), size.into()),
                None => output::Segments::one(payload.as_mut()),
            },
        }
    }

    pub fn packet_count(&self) -> num::NonZero<usize> {
        match &self.0 {
            Kind::Suffix(_, _) => num::NonZero::<usize>::MIN,
            Kind::Admitted(_, payload) => payload.packet_count().into(),
        }
    }

    pub fn byte_len(&self) -> usize {
        self.payload().len()
    }

    pub const fn is_segmented(&self) -> bool {
        match &self.0 {
            Kind::Admitted(_, payload) => payload.segment_size().is_some(),
            Kind::Suffix(..) => false,
        }
    }

    pub const fn is_suffix(&self) -> bool {
        matches!(self.0, Kind::Suffix(..))
    }

    pub(in crate::runtime) const fn segment_size(&self) -> Option<num::NonZero<u16>> {
        match &self.0 {
            Kind::Admitted(_, payload) => payload.segment_size(),
            Kind::Suffix(..) => None,
        }
    }

    pub(in crate::runtime::mux) fn into_storage(self) -> Vec<u8> {
        match self.0 {
            Kind::Suffix(_, payload) => payload.into_storage(),
            Kind::Admitted(_, payload) => payload.into_payload().into_inner(),
        }
    }
}

impl buffer::Residency for Flight {
    fn resident(&self) -> usize {
        match &self.0 {
            Kind::Suffix(_, payload) => payload.resident(),
            Kind::Admitted(_, payload) => payload.resident(),
        }
    }
}

mod raw {
    #![allow(unsafe_code)]

    use super::{Flight, Kind, Payload, Peer, ThreadBound, Value, output};
    use crate::{conn::wire::permits, runtime::Gso};
    use o3::{
        buffer::{
            bytes::bounded,
            write::{self, SpareExt as _},
        },
        depot::queue::ring,
    };

    impl<'storage> permits::Reservation for output::Packet<'storage> {
        type Validated = (
            ring::Vacant<'storage, ring::Fifo<Flight>>,
            &'storage mut usize,
            &'storage mut usize,
            Flight,
        );

        fn capacity(&self) -> usize {
            self.packet.capacity()
        }

        fn spare(&mut self) -> write::Spare<'_> {
            self.packet.spare()
        }

        #[inline(always)]
        fn validate(self, overhead: usize) -> Option<Self::Validated> {
            if self.packet.len() <= overhead {
                self.rollback();
                return None;
            }
            let packet = self.packet.commit();
            // SAFETY: this private packet starts empty and retains its original
            // u16 payload limit plus the at-most-31-byte peer prefix through staging.
            let packet = Value::from_raw(unsafe { bounded::raw::Input::new(packet) });
            let output::Reservation {
                vacant,
                packets,
                bytes,
                ..
            } = self.slot;
            Some((
                vacant,
                packets,
                bytes,
                Flight(
                    Kind::Admitted(self.peer, Payload::from(packet)),
                    ThreadBound::NEW,
                ),
            ))
        }

        #[inline(always)]
        fn publish((vacant, packets, bytes, packet): Self::Validated) {
            output::Pending::commit(vacant, packets, bytes, packet);
        }

        #[inline(always)]
        fn rollback(self) {
            self.slot.recycle(self.packet.into_inner());
        }
    }

    impl Gso<'_> {
        pub(in crate::runtime) fn finish(mut self, addr: Peer) -> usize {
            self.seal();
            let outgoing = match self.batch.finish() {
                Err(bytes) => {
                    self.slot.recycle(bytes);
                    return 0;
                }
                Ok(payload) => Flight(Kind::Admitted(addr, payload), ThreadBound::NEW),
            };
            self.slot.commit(outgoing).get()
        }
    }

    // The original 64-bit Flight is 104 bytes, including its enum tag.
    const _: () = assert!(size_of::<Flight>() == 104);
}
