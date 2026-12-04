use crate::conn;
use crate::conn::output::journals::table::Table;
use crate::conn::output::{
    control::{encode, journal::storage},
    journals::{self, pools},
};
use crate::conn::stream::state::transmit::log::{self, journal};
use crate::conn::wire::crypto::tx::stores;
use crate::stream;
use crate::wire::packet::header;
use o3::depot::{array, capacity};
use std::{num::NonZero, time};

/// # Safety
/// The same frozen emission retains its Machine, selected owners, exact admitted counts
/// and nonzero inner length through stream and packet admission without mutation.
pub(in crate::conn::output) unsafe fn record<
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    const CONTROLS: usize,
    const STREAMS: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    controls: &mut array::Vec<encode::Written, CONTROLS>,
    streams: &mut array::Vec<journal::Entry, STREAMS>,
    pending: usize,
    sent: u64,
    epoch: conn::Epoch,
    pn: header::Number,
    next: NonZero<usize>,
    tx: journals::Transmission,
    now: time::Instant,
    bytes: u16,
    crypto: Option<stores::Key>,
) {
    let Table {
        rings,
        pools,
        len,
        flight,
    } = &mut conn.egress.recovery.packet_journals;
    let window = epoch.bind_mut(rings);
    let capacity = window.block.extent().get();
    let state = window.block.state_mut();
    let physical = state.physical(capacity, state.len.get());
    // SAFETY: the same fit proved nonzero bytes; this vacant tail stays exclusive.
    let packet = unsafe {
        (&mut *window.block.as_mut_ptr().add(physical)).write(journals::Packet::new(
            tx,
            pn,
            now,
            NonZero::new_unchecked(bytes),
        ))
    };
    packet.crypto = crypto;
    let charged = packet.flight();
    if STREAMS != 0 {
        // SAFETY: these are the unchanged selections and approved scalar totals.
        unsafe {
            log::raw::commit_streams(
                &mut conn.streams.state.transmit,
                streams,
                conn.scratch.frames.as_chunks::<4>().0,
                pending,
                sent,
                pools,
                packet,
            )
        };
    }
    if CONTROLS != 0 {
        let mut controls = controls.drain();
        while let Some(delivery) = controls.next() {
            let sent = delivery.sent();
            let handle = delivery.handle();
            // SAFETY: this same frozen selection retained Pending and revision
            // from encoding through the original packet-table admission.
            unsafe {
                storage::raw::commit(
                    &mut conn.control.storage,
                    handle,
                    delivery.state(),
                    &mut conn.streams.state.receive,
                    &mut conn.streams.state.peer_initiated,
                )
            };
            // SAFETY: each removal adjusts every remaining position receipt.
            unsafe {
                encode::raw::Sent::into(
                    sent,
                    &mut conn.control.probe,
                    &mut conn.path.local,
                    controls.as_mut_slice(),
                    usize::from(packet.bytes_sent.get()),
                )
            };
            // SAFETY: this is one of the unchanged, admitted control carriers.
            unsafe { pools::raw::push_control(pools, packet, handle) };
        }
    }
    *len = next.get();
    *flight += charged;
    let state = window.block.state_mut();
    state.len = capacity::Count::new(state.len.raw() + 1);
}
