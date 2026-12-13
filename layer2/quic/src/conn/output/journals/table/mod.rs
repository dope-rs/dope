use crate::conn::output::control::journal::storage;
use crate::conn::output::control::{self, encode, revision};
use crate::conn::output::journals::pools;
use crate::conn::output::transmit::packet::records::Frames;
use std::{marker::PhantomData, num::NonZero, time};

use o3::depot::{
    arena::linked,
    array,
    capacity::{Count, Reason},
    queue::ring,
};

use crate::conn::life::options::capacity;
use crate::conn::output::{self, cc, journals, recovery};
use crate::conn::stream::state::{State, transmit::log};
use crate::conn::wire::{crypto::tx::stores, path, tls};
use crate::proto::recovery::numbers::{Packet, PnSpace, Space};
use crate::proto::recovery::{INITIAL_RTT, PACKET_THRESHOLD};
use crate::wire::packet::{header, kind};
use crate::{conn, stream};

pub struct Table {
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

impl<'a, K: Space> Vacant<'a, K> {
    pub(in crate::conn::output) fn budget(&self) -> journals::Demand {
        self.table.pools.budget()
    }

    pub(in crate::conn::output) fn try_packet(self) -> Result<Record<'a, K>, Reason> {
        self.try_reserve(journals::Demand::ZERO)
    }

    pub(in crate::conn::output) fn try_reserve(
        self,
        demand: journals::Demand,
    ) -> Result<Record<'a, K>, Reason> {
        Ok(Record {
            reservation: self.table.pools.reserve(lane(K::EPOCH), demand)?,
            len: &mut self.table.len,
            flight: &mut self.table.flight,
            next: self.next,
            kind: self.kind,
        })
    }
}

pub(in crate::conn::output) struct Record<'a, K> {
    reservation: journals::Reservation<'a>,
    len: &'a mut usize,
    flight: &'a mut u32,
    kind: PhantomData<K>,
    next: NonZero<usize>,
}

impl<K: Space> Record<'_, K> {
    pub(in crate::conn::output) fn table(&self) -> View<'_> {
        View(self.reservation.rings())
    }

    pub(in crate::conn::output) fn commit<
        B: stream::Recv,
        const CONTROLS: usize,
        const STREAMS: usize,
    >(
        self,
        (control, path): (&mut control::State, &mut path::State),
        state: &mut State<'_, B>,
        frames: &mut Frames<'_, CONTROLS, STREAMS>,
        totals: (usize, u64),
        sent: &journals::Sent,
        crypto: Option<stores::Key>,
    ) {
        let (data, meta) = sent.tracked(crypto);
        let charged = meta.flight();
        let mut pending = self.reservation.insert(data, meta);
        if STREAMS != 0 {
            log::commit_streams(
                &mut state.transmit,
                &mut frames.streams,
                frames.selected.as_chunks::<4>().0,
                totals.0,
                totals.1,
                &mut pending.second(),
            );
        }
        if CONTROLS != 0 {
            let bytes = usize::from(sent.bytes_sent.get());
            let mut controls = frames.controls.drain();
            while let Some(delivery) = controls.next() {
                let (handle, revision, sent) = delivery.into_parts();
                storage::commit(
                    &mut control.storage,
                    handle,
                    revision,
                    &mut state.receive,
                    &mut state.peer_initiated,
                );
                encode::Sent::into(
                    sent,
                    &mut control.probe,
                    &mut path.local,
                    controls.as_mut_slice(),
                    bytes,
                );
                if pending.first().push(handle).is_err() {
                    unreachable!("carrier")
                }
            }
        }
        *self.len = self.next.get();
        *self.flight += charged;
        pending.publish();
    }
}

const fn lane(epoch: conn::Epoch) -> array::Index<3> {
    *epoch.bind(&[
        array::Index::at::<0>(),
        array::Index::at::<1>(),
        array::Index::at::<2>(),
    ])
}

pub(in crate::conn::output) struct View<'a>(&'a [ring::raw::Window<journals::Packet>; 3]);

impl View<'_> {
    pub(in crate::conn::output) fn loss_sent(
        &self,
        epoch: conn::Epoch,
        largest: u64,
    ) -> Option<time::Instant> {
        let lowest = largest.saturating_sub(PACKET_THRESHOLD - 1);
        let (front, back) = epoch.bind(self.0).as_slices();
        let (run, tail) = match back.first() {
            Some(row) if row.data.pn.get() <= lowest => (back, &[][..]),
            _ => (front, back),
        };
        let offset = run.partition_point(|row| row.data.pn.get() < lowest);
        run.iter()
            .skip(offset)
            .chain(tail)
            .take_while(|row| row.data.pn.get() <= largest)
            .map(|row| row.data.sent_time)
            .min()
    }

    pub(in crate::conn::output) fn has_elicit(&self, epoch: conn::Epoch) -> bool {
        let (front, back) = epoch.bind(self.0).as_slices();
        front
            .iter()
            .chain(back)
            .any(|row| row.meta.transmission.is_eliciting() && row.meta.transmission.is_flight())
    }
}

impl Table {
    pub(in crate::conn::output) fn new(
        limit: capacity::Capacity<capacity::Packet>,
        ctrl: capacity::Capacity<capacity::Control>,
        stream: capacity::Capacity<capacity::Stream>,
    ) -> Self {
        let crypto = Count::new(limit.crypto_epoch().as_u32());
        let limits = [crypto, crypto, Count::new(limit.as_u32())];
        Self {
            pools: pools::Pools::new(limits, ctrl.get(), stream.get()),
            len: 0,
            flight: 0,
        }
    }

    pub(in crate::conn::output) fn table(&self) -> View<'_> {
        View(self.pools.store.rings())
    }

    pub(in crate::conn) fn resident(&self) -> usize {
        self.pools.resident()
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

    /// Requires room for this packet and `spare` further records.
    pub(in crate::conn::output) fn can_append(
        &self,
        epoch: conn::Epoch,
        pn: u64,
        spare: u8,
    ) -> bool {
        let rings = self.pools.store.rings();
        let ring = epoch.bind(rings);
        usize::from(spare) < conn::Epoch::Application.bind(rings).limit() - self.len
            && (epoch == conn::Epoch::Application || usize::from(spare) < ring.limit() - ring.len())
            && pn.checked_add(u64::from(spare)).is_some()
            && ring
                .edge::<true>()
                .is_none_or(|last| last.data.pn.get() < pn)
    }

    pub fn count(&self, epoch: conn::Epoch) -> usize {
        epoch.bind(self.pools.store.rings()).len()
    }

    pub(in crate::conn::output) fn discard(&mut self, epoch: conn::Epoch) {
        let mut scan = self.pools.store.scan::<false>(lane(epoch));
        while let Some(row) = scan.entry() {
            let (packet, _, _) = row.detach();
            self.flight -= packet.meta.flight();
        }
        self.len -= scan.finish();
    }

    pub(in crate::conn) fn requeue<'d, const EARLY: bool, const DOMAIN: u8, B: stream::Recv>(
        &mut self,
        control: &mut control::State,
        session: &mut tls::Handshake<DOMAIN>,
        streams: &mut State<'d, B>,
    ) {
        let mut scan = self
            .pools
            .store
            .scan::<false>(lane(conn::Epoch::Application));
        while let Some(mut row) = scan.entry() {
            if !EARLY || row.get_mut().1.transmission.is_early() {
                let packet = row.detach();
                self.flight -= packet.0.meta.flight();
                lose_packet(packet, control, session, streams);
            } else {
                row.keep();
            }
        }
        self.len -= scan.finish();
    }
}

type Removed<'a> = (
    &'a journals::Packet,
    linked::Drain<'a, revision::Key>,
    linked::Drain<'a, journals::Stream>,
);

fn lose_packet<'d, const DOMAIN: u8, B: stream::Recv>(
    (packet, controls, sends): Removed<'_>,
    control: &mut control::State,
    session: &mut tls::Handshake<DOMAIN>,
    streams: &mut State<'d, B>,
) {
    if let Some(handle) = packet.data.crypto {
        session.crypto.deliveries.lose(handle);
    }
    for handle in controls {
        storage::lose(&mut control.storage, handle, streams);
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
            let mut scan = pools.store.scan::<false>(lane(epoch));
            while let Some(mut row) = scan.entry() {
                let (packet, _) = row.get_mut();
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
                let detached = row.detach();
                let packet = &detached.0.data;
                let meta = &detached.0.meta;
                *flight -= meta.flight();
                let sent = packet.sent_time;
                let probe = cc::Packet::from_epoch(epoch, packet.pn)
                    .and_then(|packet| cc.packet_lost(packet));
                let reduce = meta.transmission.is_flight() && probe.is_none();
                let elicits = meta.transmission.is_eliciting() && reduce;
                if let Some(period) = period
                    && matches!(
                        epoch.bind_mut(&mut recovery.streaks).lost(
                            packet.pn,
                            sent,
                            elicits,
                            meta.transmission.has_after(),
                            period,
                        ),
                        recovery::Finding::Persistent
                    )
                {
                    persist = true;
                }
                lose_packet(detached, control, session, streams);
                any = true;
                if reduce {
                    latest = Some(latest.map_or(sent, |latest: time::Instant| latest.max(sent)));
                }
            }
            *total -= scan.finish();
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
