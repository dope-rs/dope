use crate::conn::output::control;
use crate::conn::output::control::journal::storage;
use crate::conn::output::journals::{pools, window};
use std::{marker::PhantomData, num::NonZero, time};

use o3::depot::capacity::Reason;

use crate::conn::life::options::capacity;
use crate::conn::output::{self, cc, journals, recovery};
use crate::conn::stream::state::State;
use crate::conn::wire::tls;
use crate::proto::recovery::numbers::{Packet, PnSpace, Space};
use crate::proto::recovery::{INITIAL_RTT, PACKET_THRESHOLD};
use crate::wire::packet::{header, kind};
use crate::{conn, stream};

pub struct Table {
    rings: [journals::Window; 3],
    pub(in crate::conn::output) pools: pools::Pools,
    len: usize,
    /// At most u16::MAX live packets each own at most u16::MAX bytes.
    flight: u32,
}

pub(in crate::conn::output) struct Vacant<'a, K> {
    table: &'a mut Table,
    next: NonZero<usize>,
    kind: PhantomData<K>,
}

impl<K: Space> Vacant<'_, K> {
    pub(in crate::conn::output) fn budget(&self) -> journals::Demand {
        self.table.pools.budget()
    }

    pub(in crate::conn::output) fn try_packet(self) -> Result<NonZero<usize>, Reason> {
        K::EPOCH
            .bind_mut(&mut self.table.rings)
            .try_grow()?
            .commit();
        Ok(self.next)
    }

    pub(in crate::conn::output) fn try_reserve(
        self,
        demand: journals::Demand,
    ) -> Result<NonZero<usize>, Reason> {
        let controls = self.table.pools.controls.plan(demand.controls.get())?;
        let streams = self.table.pools.streams.plan(demand.streams.get())?;
        let ring = K::EPOCH.bind_mut(&mut self.table.rings).try_grow()?;
        let controls = controls.try_alloc()?;
        let streams = streams.try_alloc()?;
        ring.commit();
        controls.commit();
        streams.commit();
        Ok(self.next)
    }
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

    pub(in crate::conn::output) fn datagram(
        &mut self,
        space: &PnSpace,
    ) -> Option<(Packet, Vacant<'_, kind::OneRtt>)> {
        let number = space.next()?;
        let entry = self.vacant::<kind::OneRtt>(number.protected(), 1).ok()?;
        Some((number, entry))
    }

    pub(in crate::conn::output) fn vacant<K: Space>(
        &mut self,
        pn: header::Number,
        spare: u8,
    ) -> Result<Vacant<'_, K>, Reason> {
        if !self.can_append(K::EPOCH, pn.get(), spare) {
            return Err(Reason::Full);
        }
        Ok(Vacant {
            next: NonZero::<usize>::MIN.saturating_add(self.len),
            table: self,
            kind: PhantomData,
        })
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
        ring.since(lowest)
            .take_while(|packet| packet.pn.get() <= largest)
            .map(|packet| packet.sent_time)
            .min()
    }

    /// Requires room for this packet and `spare` further records.
    pub(in crate::conn::output) fn can_append(
        &self,
        epoch: conn::Epoch,
        pn: u64,
        spare: u8,
    ) -> bool {
        let ring = epoch.bind(&self.rings);
        usize::from(spare) < self.limit() - self.len
            && (epoch == conn::Epoch::Application || usize::from(spare) < ring.limit() - ring.len())
            && pn.checked_add(u64::from(spare)).is_some()
            && window::raw::edge::<true>(ring).is_none_or(|last| last.pn.get() < pn)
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
        ring.retain::<false, _>(total, |scan| {
            while let Some(row) = scan.next() {
                let packet = row.remove();
                *flight -= packet.flight();
                drop(pools::raw::drain(pools, packet));
            }
        });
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
        ring.retain::<false, _>(total, |scan| {
            while let Some(mut row) = scan.next() {
                if !EARLY || row.packet().transmission.is_early() {
                    let packet = row.remove();
                    *flight -= packet.flight();
                    lose_packet(pools, packet, control, session, streams);
                } else {
                    row.keep();
                }
            }
        });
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
    let (controls, sends) = pools::raw::drain(pools, packet);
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
            ring.retain::<false, _>(total, |scan| {
                while let Some(mut row) = scan.next() {
                    let packet = row.packet();
                    let pn = packet.pn.get();
                    if pn >= limit {
                        if pn > largest {
                            break;
                        }
                        let Some(cutoff) = cutoff else {
                            break;
                        };
                        if packet.sent_time > cutoff {
                            row.keep();
                            continue;
                        }
                    }
                    let packet = row.remove();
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
                        latest =
                            Some(latest.map_or(sent, |latest: time::Instant| latest.max(sent)));
                    }
                }
            });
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
    assert!(size_of::<Table>() == 15 * size_of::<usize>());
};

pub(in crate::conn) mod ack;
pub(in crate::conn::output) mod raw;
