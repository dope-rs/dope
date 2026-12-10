use crate::{
    conn::{self, id, output::transmit},
    runtime::{endpoint, mux::output::Flight},
};
use dope::core::io::datagram;
use o3::alloc::VecExt as _;
use std::{mem::take, net::SocketAddr, num::NonZero};

const ENTRY: usize = 16;
const _: () = assert!(1 + ENTRY * conn::MAX_BATCH_PACKETS < conn::MIN_INITIAL_LEN);

pub(in crate::runtime) struct Gso<'a> {
    pub(in crate::runtime) batch: datagram::raw::GsoBatch<'a>,
    tail: *mut u8,
    participants: u8,
    slot: endpoint::raw::Reservation<'a>,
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

    const fn footer(peers: usize) -> usize {
        1 + ENTRY * peers
    }

    pub(super) const fn wire_room(bytes: usize, peers: usize) -> usize {
        bytes.saturating_sub(Self::footer(peers))
    }

    pub(super) fn try_new(
        slot: endpoint::raw::Reservation<'a>,
        limits: datagram::GsoLimits,
        bytes: &'a mut Vec<u8>,
        wire: usize,
        peers: usize,
    ) -> Result<Self, transmit::Admission> {
        let required = wire + Self::footer(peers);
        if bytes.capacity() < required {
            drop(take(bytes));
            *bytes = Vec::try_new(required).map_err(|error| transmit::Admission::Payload {
                error,
                requested: required,
            })?;
        }
        let tail = bytes.as_mut_ptr().wrapping_add(bytes.capacity() - 1);
        Ok(Self {
            batch: datagram::raw::GsoBatch::new(limits, bytes, wire),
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
}
