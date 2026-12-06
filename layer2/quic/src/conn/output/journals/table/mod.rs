use crate::conn::output::control;
use crate::conn::output::control::journal::storage;
use crate::conn::output::journals::pools;
use std::{num::NonZero, time};

use o3::depot::capacity::Reason;

use crate::conn::life::options::capacity;
use crate::conn::output::{self, cc, journals, recovery};
use crate::conn::stream::state::State;
use crate::conn::wire::tls;
use crate::proto::recovery::{INITIAL_RTT, PACKET_THRESHOLD};
use crate::wire::packet::header;
use crate::{conn, stream};

pub struct Table {
    rings: [journals::Window; 3],
    pub(in crate::conn::output) pools: pools::Pools,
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
            pools: pools::Pools::new(ctrl.get(), stream.get()),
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

    pub const fn flight(&self) -> u64 {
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

    fn limit(&self) -> usize {
        conn::Epoch::Application.bind(&self.rings).limit()
    }

    pub(in crate::conn::output) fn loss_sent(
        &self,
        epoch: conn::Epoch,
        largest: u64,
    ) -> Option<time::Instant> {
        let ring = epoch.bind(&self.rings);
        let lowest = largest.saturating_sub(PACKET_THRESHOLD - 1);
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

    pub fn count(&self, epoch: conn::Epoch) -> usize {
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
        control: &mut control::State,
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
    pools: &mut pools::Pools,
    packet: &mut journals::Packet,
    control: &mut control::State,
    session: &mut tls::Handshake<DOMAIN>,
    streams: &mut State<'d, B>,
) {
    let crypto = packet.crypto;
    let (controls, sends) = pools.drain(packet);
    if let Some(handle) = crypto {
        session.crypto.deliveries.lose(handle);
    }
    for handle in controls {
        storage::raw::lose(&mut control.storage, handle, streams);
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

pub(in crate::conn) fn try_loss<'d, const DOMAIN: u8, B: stream::Recv>(
    egress: &mut output::Egress,
    control: &mut control::State,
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
            let limit = largest.saturating_sub(PACKET_THRESHOLD - 1);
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
                            packet.transmission.has_after(),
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
        cc.finish(now, recovery.rtt.smoothed_rtt.unwrap_or(INITIAL_RTT));
    }
    Ok(any)
}

const _: () = {
    assert!(usize::BITS <= 64);
    assert!(std::mem::size_of::<Table>() == 15 * std::mem::size_of::<usize>());
};

mod ack;
pub(in crate::conn::output) mod raw;
