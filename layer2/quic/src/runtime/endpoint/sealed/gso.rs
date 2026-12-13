use crate::{
    Contributor,
    conn::{self, id, output::transmit},
    runtime::{
        endpoint::sealed::Reservation,
        mux::output::{Flight, Opening},
    },
};
use dope::core::io::datagram::{self, payload::GsoBatch};
use o3::buffer::write;
use std::{net::SocketAddr, num::NonZero};

type Footer = write::raw::Footer<Contributor>;
type Batch<'a> = GsoBatch<'a, write::raw::Entries<Contributor>>;
const _: () = {
    assert!(conn::MAX_BATCH_PACKETS <= u8::MAX as usize);
    assert!(Footer::extent(conn::MAX_BATCH_PACKETS as u8) < conn::MIN_INITIAL_LEN);
};

pub(in crate::runtime) struct Gso<'a> {
    batch: Batch<'a>,
    slot: Reservation<'a>,
}

impl<'a> Gso<'a> {
    pub(super) fn capacity(
        limits: datagram::GsoLimits,
        bytes: usize,
        outer: NonZero<usize>,
        packets: usize,
    ) -> usize {
        let wire = (packets * outer.get()).min(limits.max_bytes().into_raw());
        packets.saturating_sub(usize::from(wire > Self::wire_room(bytes, packets)))
    }

    pub(super) const fn wire_room(bytes: usize, peers: usize) -> usize {
        bytes.saturating_sub(Footer::extent(peers as u8))
    }

    pub(super) fn try_new(
        slot: Reservation<'a>,
        limits: datagram::GsoLimits,
        bytes: &'a mut Vec<u8>,
        wire: usize,
        peers: usize,
    ) -> Result<Self, transmit::Admission> {
        let batch =
            GsoBatch::try_footer(limits, bytes, wire, peers as u8).map_err(|(error, bytes)| {
                transmit::Admission::Payload {
                    error,
                    requested: bytes,
                }
            })?;
        Ok(Self { batch, slot })
    }

    pub(in crate::runtime) fn sink<I: Copy, const ID: u8>(
        &mut self,
        handle: id::Handle<I, ID>,
        path: NonZero<u64>,
    ) -> (&mut Batch<'a>, Contributor) {
        (
            &mut self.batch,
            (handle.position(), handle.generation(), path),
        )
    }

    pub(in crate::runtime) fn finish(self, address: SocketAddr, opening: Option<Opening>) -> usize {
        let payload = match self.batch.finish() {
            Err(bytes) => {
                self.slot.recycle(bytes);
                return 0;
            }
            Ok(payload) => payload,
        };
        self.slot
            .commit(Flight::new(address, payload.left().right(), opening))
            .get()
    }
}
