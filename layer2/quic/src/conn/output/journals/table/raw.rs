use crate::conn;
use crate::conn::output::journals::table::Table;
use crate::conn::output::transmit::packet::records::Frames;
use crate::conn::output::{
    control::{encode, journal::storage},
    journals::{self, pools},
};
use crate::conn::stream::state::{State, transmit::log};
use crate::stream;
use o3::depot::capacity;
use std::num::NonZero;

pub(in crate::conn::output) struct Record<K> {
    pub(in crate::conn::output) kind: std::marker::PhantomData<K>,
    pub(in crate::conn::output) pending: usize,
    pub(in crate::conn::output) sent: u64,
    pub(in crate::conn::output) next: NonZero<usize>,
}

impl<K: crate::proto::recovery::numbers::Space> Record<K> {
    /// # Safety
    /// The same frozen emission retains its Machine, selected owners, exact admitted counts
    /// and nonzero inner length through stream and packet admission without mutation.
    pub(in crate::conn::output) unsafe fn commit<
        const DOMAIN: u8,
        B: stream::Recv,
        const CONTROLS: usize,
        const STREAMS: usize,
    >(
        self,
        protocol: &mut conn::Protocol<DOMAIN>,
        state: &mut State<'_, B>,
        frames: &mut Frames<'_, CONTROLS, STREAMS>,
        sent: &journals::Sent,
        crypto: Option<crate::conn::wire::crypto::tx::stores::Key>,
    ) {
        let Table {
            rings,
            pools,
            len,
            flight,
        } = &mut protocol.egress.recovery.packet_journals;
        let window = K::EPOCH.bind_mut(rings);
        let capacity = window.block.extent().get();
        let ring = window.block.state_mut();
        let physical = ring.physical(capacity, ring.len.get());
        // SAFETY: admission retained this vacant tail through sealing.
        let packet =
            unsafe { (&mut *window.block.as_mut_ptr().add(physical)).write(sent.tracked(crypto)) };
        let charged = packet.flight();
        if STREAMS != 0 {
            // SAFETY: these are the unchanged selections and approved scalar totals.
            unsafe {
                log::raw::commit_streams(
                    &mut state.transmit,
                    &mut frames.streams,
                    frames.selected.as_chunks::<4>().0,
                    self.pending,
                    self.sent,
                    pools,
                    packet,
                )
            };
        }
        if CONTROLS != 0 {
            let mut controls = frames.controls.drain();
            while let Some(delivery) = controls.next() {
                let (handle, revision, sent) = delivery.into_parts();
                // SAFETY: this same frozen selection retained Pending and revision
                // from encoding through the original packet-table admission.
                unsafe {
                    storage::raw::commit(
                        &mut protocol.control.storage,
                        handle,
                        revision,
                        &mut state.receive,
                        &mut state.peer_initiated,
                    )
                };
                // SAFETY: each removal adjusts every remaining position receipt.
                unsafe {
                    encode::raw::Sent::into(
                        sent,
                        &mut protocol.control.probe,
                        &mut protocol.path.local,
                        controls.as_mut_slice(),
                        usize::from(packet.bytes_sent.get()),
                    )
                };
                // SAFETY: this is one of the unchanged, admitted control carriers.
                unsafe { pools::raw::push_control(pools, packet, handle) };
            }
        }
        *len = self.next.get();
        *flight += charged;
        let state = window.block.state_mut();
        state.len = capacity::Count::new(state.len.raw() + 1);
    }
}
