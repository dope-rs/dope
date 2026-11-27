use std::{num::NonZero, time};

use dope::core::io::datagram::GsoLimits;
use o3::alloc::VecExt as _;

use crate::conn::{id, output::transmit, wire::packet};
use crate::{
    runtime::{Gso, mux::output},
    stream,
};

const ENTRY: usize = 16;
const _: () = assert!(
    1 + ENTRY * crate::conn::MAX_BATCH_PACKETS < crate::proto::datagram::Size::MIN.get() as usize
);

impl<'a> Gso<'a> {
    pub(super) fn capacity<const SHARED: bool>(
        limits: GsoLimits,
        bytes: usize,
        outer: NonZero<usize>,
        packets: usize,
    ) -> usize {
        let wire = (packets * outer.get()).min(limits.max_bytes().into_raw());
        let participants = if SHARED { packets } else { 1 };
        packets.saturating_sub(usize::from(wire + 1 + ENTRY * participants > bytes))
    }

    pub(super) fn try_new(
        slot: output::Reservation<'a>,
        limits: GsoLimits,
        bytes: &'a mut Vec<u8>,
        packets: usize,
        outer: usize,
        participants: usize,
    ) -> Result<Self, crate::conn::output::transmit::Admission> {
        let wire = (packets * outer).min(limits.max_bytes().into_raw());
        let required = wire + 1 + ENTRY * participants;
        if bytes.capacity() < required {
            drop(std::mem::take(bytes));
            *bytes = Vec::try_new(required).map_err(|error| packet::Allocation::Payload {
                error,
                requested: required,
            })?;
        }
        let tail = bytes.as_mut_ptr().wrapping_add(bytes.capacity() - 1);
        Ok(Self {
            batch: dope::core::io::datagram::GsoBatch::new(limits, bytes),
            tail,
            participants: 0,
            slot,
        })
    }

    pub(super) fn append<'d, I: Copy, const ID: u8, B: stream::Recv, const RECONCILE: bool>(
        &mut self,
        handle: id::Handle<I, ID>,
        path: NonZero<u64>,
        mut emission: transmit::Emission<'_, 'd, ID, B, RECONCILE>,
        now: time::Instant,
        packets: usize,
        bytes: usize,
        peer: crate::proto::path::Peer,
    ) -> (Option<transmit::Destination>, Result<(), transmit::Error>) {
        let before = self.batch.packets();
        let result = emission.send_gso(&mut self.batch, now, packets, bytes, peer);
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
        result
    }

    pub(super) fn seal(&mut self) {
        // SAFETY: this footer belongs to the first reserved, still-owned Vec.
        unsafe { self.tail.write(self.participants) };
    }
}

pub(super) fn participants(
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

// SAFETY: this move retains the original Flight, allocation and visible byte extent.
unsafe impl o3::buffer::raw::Input<super::mux::output::Flight> for super::mux::output::Flight {
    fn bytes(&self) -> &[u8] {
        self.payload()
    }

    fn into_item(self) -> (Self, impl for<'a> FnOnce(&'a mut Self) -> &'a mut [u8]) {
        (self, Self::payload_mut)
    }
}
