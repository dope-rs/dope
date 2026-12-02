use crate::conn::output::control::journal::storage;
use std::{num::NonZero, time};

use o3::depot::capacity::Reason;

use crate::conn::machine::storage::capacity;
use crate::conn::output::control;
use crate::conn::output::{self, cc, journals, recovery};
use crate::conn::stream::{State, event::queue, state::transmit::log::acks};
use crate::conn::wire::tls;
use crate::proto::recovery::rtt;
use crate::stream::release;
use crate::wire::{frame::ack::ranges, packet::header};
use crate::{conn, stream};

pub(in crate::conn) struct Table {
    rings: [journals::Window; 3],
    pools: journals::Pools,
    len: usize,
    /// At most u16::MAX live packets each own at most u16::MAX bytes.
    flight: u32,
}

impl Table {
    pub(in crate::conn::output) fn new(
        limit: capacity::Capacity<capacity::Packet>,
        ctrl: capacity::Capacity<capacity::Control>,
        stream: capacity::Capacity<capacity::Stream>,
    ) -> Self {
        let crypto = limit.crypto_epoch();
        Self {
            rings: [
                journals::Window::with_limit(crypto),
                journals::Window::with_limit(crypto),
                journals::Window::with_limit(limit),
            ],
            pools: journals::Pools::new(ctrl.get(), stream.get()),
            len: 0,
            flight: 0,
        }
    }

    pub(in crate::conn) fn resident(&self) -> usize {
        self.rings
            .iter()
            .map(journals::Window::resident)
            .fold(self.pools.resident(), usize::saturating_add)
    }

    pub(in crate::conn) const fn flight(&self) -> u64 {
        self.flight as u64
    }

    pub(in crate::conn::output) fn try_reserve(
        &mut self,
        epoch: conn::Epoch,
        pn: header::Number,
        demand: journals::Demand,
    ) -> Result<NonZero<usize>, Reason> {
        let next = NonZero::<usize>::MIN
            .checked_add(self.len)
            .ok_or(Reason::Full)?;
        if next.get() > self.limit() || !self.pools.can_admit(demand) {
            return Err(Reason::Full);
        }
        let Self { rings, pools, .. } = self;
        let ring = epoch.bind_mut(rings).try_grow(pn)?;
        let pools = pools.try_grow(demand)?;
        ring.commit();
        pools.commit();
        Ok(next)
    }

    pub(in crate::conn::output) fn has_carriers(&self, controls: usize, streams: usize) -> bool {
        self.pools.has_room(controls, streams)
    }

    fn limit(&self) -> usize {
        conn::Epoch::Application.bind(&self.rings).limit()
    }

    pub(in crate::conn::output) fn loss_sent(
        &self,
        epoch: conn::Epoch,
        largest: u64,
    ) -> Option<time::Instant> {
        let ring = epoch.bind(&self.rings);
        let lowest = largest.saturating_sub(rtt::PACKET_THRESHOLD - 1);
        (lowest..=largest)
            .filter_map(|pn| ring.get(pn))
            .map(|packet| packet.sent_time)
            .min()
    }

    pub(in crate::conn::output) fn has_room_for(
        &self,
        epoch: conn::Epoch,
        pn: u64,
        needed: usize,
    ) -> bool {
        self.len.saturating_add(needed) <= self.limit()
            && epoch.bind(&self.rings).has_room_for(pn, needed)
    }

    pub(in crate::conn) fn count(&self, epoch: conn::Epoch) -> usize {
        epoch.bind(&self.rings).len()
    }

    pub(in crate::conn::output) fn has_elicit(&self, epoch: conn::Epoch) -> bool {
        epoch
            .bind(&self.rings)
            .values()
            .any(|packet| packet.transmission.is_eliciting() && packet.transmission.is_flight())
    }

    pub(in crate::conn::output) fn discard(&mut self, epoch: conn::Epoch) {
        let Self {
            rings,
            pools,
            len: total,
            flight,
        } = self;
        let ring = epoch.bind_mut(rings);
        let len = ring.len();
        for offset in 0..len {
            // SAFETY: this lexical pass owns the unchanged window and visits each original row once.
            let packet = unsafe { ring.packet_at(offset) };
            *flight -= packet.flight();
            drop(pools.drain(packet));
        }
        // SAFETY: every original packet and both carrier lists have been consumed.
        unsafe { ring.finish::<false>(len, len, 0, total) };
    }

    pub(in crate::conn) fn requeue<'d, const EARLY: bool, const DOMAIN: u8, B: stream::Recv>(
        &mut self,
        control: &mut control::Pending,
        session: &mut tls::Handshake<DOMAIN>,
        streams: &mut State<'d, B>,
    ) {
        let Self {
            rings,
            pools,
            len: total,
            flight,
        } = self;
        let ring = conn::Epoch::Application.bind_mut(rings);
        let len = ring.len();
        let mut edge = 0;
        let mut holes = 0;
        for offset in 0..len {
            // SAFETY: the original bounded row is untouched; compaction only writes behind this pass.
            let packet = unsafe { ring.packet_at(offset) };
            if !EARLY || packet.transmission.is_early() {
                removed(offset, &mut edge, &mut holes);
                *flight -= packet.flight();
                lose_packet(pools, packet, control, session, streams);
            } else {
                // SAFETY: holes refer only to selected original rows preceding this survivor.
                unsafe { ring.retain::<false>(offset, holes) };
            }
        }
        // SAFETY: all survivors have moved once to the pass's retained range.
        unsafe { ring.finish::<false>(len, edge, holes, total) };
    }
}

fn lose_packet<'d, const DOMAIN: u8, B: stream::Recv>(
    pools: &mut journals::Pools,
    packet: &mut journals::Packet,
    control: &mut control::Pending,
    session: &mut tls::Handshake<DOMAIN>,
    streams: &mut State<'d, B>,
) {
    let crypto = packet.crypto;
    let (controls, sends) = pools.drain(packet);
    if let Some(handle) = crypto {
        session.crypto.lose(handle);
    }
    for handle in controls {
        storage::raw::lose(control, handle, streams);
    }
    for handle in sends {
        streams.transmit.deliveries.lose(handle);
    }
}

fn removed(step: usize, edge: &mut usize, holes: &mut usize) {
    if step == *edge {
        *edge += 1;
    } else {
        *holes += 1;
    }
}

pub(in crate::conn) fn try_ack<'d, const DOMAIN: u8, B, J, E, const TRACKED: usize>(
    egress: &mut output::Egress,
    control: &mut control::Pending,
    session: &mut tls::Handshake<DOMAIN>,
    streams: &mut State<'d, B>,
    events: &mut queue::Pending,
    effects: &mut conn::Effects<TRACKED>,
    epoch: conn::Epoch,
    delay: time::Duration,
    ranges: &ranges::Validated<'_>,
    now: time::Instant,
    mut changed: bool,
    evidence: &mut E,
    identity: J,
) -> Result<(), conn::Error>
where
    B: stream::Recv,
    J: Copy,
    E: release::Sink<J>,
{
    let largest = ranges.largest();
    let local = streams.local();
    let valid = egress.timer_validated(local);
    let mut sample = None;
    let mut elicits = false;
    let (result, boundary) = {
        let Table {
            rings,
            pools,
            len: total,
            flight,
        } = &mut egress.recovery.packet_journals;
        let ring = epoch.bind_mut(rings);
        if ring.first().is_none_or(|packet| packet.pn.get() > largest) {
            (Ok(()), Some(largest))
        } else {
            let len = ring.len();
            let (first, mut rest) = ranges.spans();
            let mut current = Some(first);
            let mut boundary = None;
            let mut edge = 0;
            let mut holes = 0;
            let mut steps = 0..len;
            let result = 'packets: loop {
                let Some(step) = steps.next() else {
                    break Ok(());
                };
                let offset = len - step - 1;
                // SAFETY: descending original rows stay initialized until their sole consumption.
                let packet = unsafe { ring.packet_at(offset) };
                let selected = loop {
                    let Some(span) = current else { break false };
                    if packet.pn.get() > span.largest() {
                        break false;
                    }
                    boundary.get_or_insert(span.largest());
                    if packet.pn.get() >= span.smallest() {
                        break true;
                    }
                    current = rest.next();
                };
                if selected {
                    removed(step, &mut edge, &mut holes);
                    *flight -= packet.flight();
                    let crypto = packet.crypto;
                    let (controls, sends) = pools.drain(packet);
                    changed = true;
                    elicits |= packet.transmission.is_eliciting();
                    if packet.pn.get() == largest {
                        sample = Some(now.saturating_duration_since(packet.sent_time));
                    }
                    egress.cc.packet_acked(
                        u64::from(packet.bytes_sent.get()),
                        packet.sent_time,
                        packet.transmission.is_flight(),
                        cc::Packet::from_epoch(epoch, packet.pn),
                    );
                    if let Some(handle) = crypto {
                        session.crypto.acknowledge(handle);
                    }
                    for handle in controls {
                        if let Err(error) =
                            storage::raw::ack(control, handle, streams, events, evidence, identity)
                        {
                            break 'packets Err(error);
                        }
                    }
                    for handle in sends {
                        acks::acknowledge(
                            streams, events, effects, handle, control, evidence, identity,
                        );
                    }
                } else {
                    if boundary.take().is_some() {
                        packet.transmission.set_ack_after();
                    }
                    // SAFETY: holes are removals above this survivor in the same descending pass.
                    unsafe { ring.retain::<true>(offset, holes) };
                }
            };
            for step in steps {
                let offset = len - step - 1;
                // SAFETY: first-error cleanup visits every untouched original row without selecting it.
                let packet = unsafe { ring.packet_at(offset) };
                if boundary.take().is_some() {
                    packet.transmission.set_ack_after();
                }
                // SAFETY: only previously visited holes are filled.
                unsafe { ring.retain::<true>(offset, holes) };
            }
            // SAFETY: selection has ended and every survivor is in its final retained position.
            unsafe { ring.finish::<true>(len, edge, holes, total) };
            if result.is_ok()
                && let Some(span) = current
            {
                boundary.get_or_insert(span.largest());
            }
            (result, boundary)
        }
    };
    if valid && elicits {
        egress.recovery.probe.count.reset();
    }
    if let Some(boundary) = boundary {
        epoch
            .bind_mut(&mut egress.recovery.streaks)
            .acknowledged(boundary);
    }
    result?;
    if elicits && let Some(sample) = sample {
        let recovery = &mut egress.recovery;
        if recovery.rtt.update(sample, delay) {
            for (streak, space) in recovery.streaks.iter_mut().zip(&recovery.spaces) {
                *streak = recovery::Streak {
                    first: None,
                    next_pn: space.next_pn,
                };
            }
        }
    }
    let lost = try_loss(egress, control, session, streams, now, changed)?;
    if changed || lost {
        egress.try_update_timer(&session.keys, local, now)?;
    }
    Ok(())
}

pub(in crate::conn::output) fn try_loss<'d, const DOMAIN: u8, B: stream::Recv>(
    egress: &mut output::Egress,
    control: &mut control::Pending,
    session: &mut tls::Handshake<DOMAIN>,
    streams: &mut State<'d, B>,
    now: time::Instant,
    changed: bool,
) -> Result<bool, conn::Timing> {
    let recovery = &egress.recovery;
    let largest = conn::Epoch::ALL.map(|epoch| {
        if recovery.packet_journals.count(epoch) == 0 {
            None
        } else {
            epoch.bind(&recovery.spaces).largest_acked
        }
    });
    let timing = if largest.iter().any(Option::is_some) {
        let cutoff = now.checked_sub(recovery.rtt.try_delay()?);
        let period = if recovery.rtt.smoothed_rtt.is_some() {
            Some(conn::Timing::try_mul(
                recovery.rtt.try_pto(recovery.peer_max_ack_delay)?,
                3,
            )?)
        } else {
            None
        };
        Some((cutoff, period))
    } else {
        None
    };
    let output::Egress { cc, recovery, .. } = egress;
    let mut any = false;
    let mut latest = None;
    let mut persist = false;
    if let Some((cutoff, period)) = timing {
        let Table {
            rings,
            pools,
            len: total,
            flight,
        } = &mut recovery.packet_journals;
        for (epoch, largest) in conn::Epoch::ALL.into_iter().zip(largest) {
            let Some(largest) = largest else { continue };
            let limit = largest.saturating_sub(rtt::PACKET_THRESHOLD - 1);
            if cutoff.is_none() && limit == 0 {
                continue;
            }
            let ring = epoch.bind_mut(rings);
            let len = ring.len();
            let mut edge = 0;
            let mut holes = 0;
            let mut offset = 0;
            while offset < len {
                // SAFETY: this offset is below the original len; compaction writes only into visited rows.
                let packet = unsafe { ring.packet_at(offset) };
                let pn = packet.pn.get();
                if pn >= limit {
                    if pn > largest {
                        break;
                    }
                    let Some(cutoff) = cutoff else {
                        break;
                    };
                    if packet.sent_time > cutoff {
                        // SAFETY: selected holes precede this retained original row.
                        unsafe { ring.retain::<false>(offset, holes) };
                        offset += 1;
                        continue;
                    }
                }
                removed(offset, &mut edge, &mut holes);
                *flight -= packet.flight();
                let sent = packet.sent_time;
                let probe = cc::Packet::from_epoch(epoch, packet.pn)
                    .and_then(|packet| cc.packet_lost(packet));
                let reduce = packet.transmission.is_flight() && probe.is_none();
                let elicits = packet.transmission.is_eliciting() && reduce;
                if let Some(period) = period
                    && matches!(
                        epoch.bind_mut(&mut recovery.streaks).lost(
                            packet.pn,
                            sent,
                            elicits,
                            packet.transmission.has_ack_after(),
                            period,
                        ),
                        recovery::Finding::Persistent
                    )
                {
                    persist = true;
                }
                lose_packet(pools, packet, control, session, streams);
                any = true;
                if reduce {
                    latest = Some(latest.map_or(sent, |latest: time::Instant| latest.max(sent)));
                }
                offset += 1;
            }
            if holes != 0 {
                for offset in offset..len {
                    // SAFETY: sorted packet numbers exclude this suffix from selection.
                    unsafe { ring.retain::<false>(offset, holes) };
                }
            }
            // SAFETY: all selection and delivery effects ended before this terminal layout update.
            unsafe { ring.finish::<false>(len, edge, holes, total) };
        }
    }
    if let Some(latest) = latest {
        cc.packets_lost(latest, now);
    }
    if persist {
        cc.collapse();
    }
    if changed || any {
        cc.finish(now, recovery.rtt.smoothed_rtt.unwrap_or(rtt::INITIAL_RTT));
    }
    Ok(any)
}

const _: () = {
    assert!(usize::BITS <= 64);
    assert!(std::mem::size_of::<Table>() == 15 * std::mem::size_of::<usize>());
};

pub(in crate::conn::output) mod raw {
    use crate::conn;
    use crate::conn::output::journals::table::Table;
    use crate::conn::output::{
        control::{encode, journal::storage},
        delivery,
        journals::{self, pools},
    };
    use crate::conn::stream::state::transmit::log::{self, journal};
    use crate::stream;
    use crate::wire::packet::header;
    use o3::depot::{array, capacity};
    use std::{num::NonZero, time};

    /// # Safety
    /// The same emission retains its frozen control/stream selections and original
    /// Machine after stream and packet-table admission, without intervening mutation.
    /// bytes is that frame's nonzero inner length; next, pending, sent and each
    /// carrier extent belong to those exact admissions.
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
        crypto: Option<delivery::CryptoKey>,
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
                        &mut conn.control,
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
                        &mut conn.control,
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
}
