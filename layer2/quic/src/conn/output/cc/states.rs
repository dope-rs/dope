use crate::conn;
use crate::proto::datagram::Size;
use crate::wire::packet::header;
use std::{num, time};

use crate::proto::path::Peer;
use crate::{
    proto::recovery::INITIAL_RTT, proto::recovery::pacer, proto::recovery::pmtud,
    proto::recovery::reno,
};

type Maximum = Size<{ pmtud::MAX_PMTU }>;

/// Application-space packet number encoded as nonzero `pn + 1`.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::conn) struct Packet(num::NonZero<u64>);

impl Packet {
    pub(in crate::conn) fn from_epoch(
        epoch: crate::conn::Epoch,
        number: header::Number,
    ) -> Option<Self> {
        if epoch != crate::conn::Epoch::Application {
            return None;
        }
        Some(Self(num::NonZero::<u64>::MIN.saturating_add(number.get())))
    }
}

/// Couples one path's congestion, pacing, and discovered MTU transitions.
pub struct State {
    cc: reno::NewReno,
    pacer: pacer::Pacer,
    pmtud: pmtud::Pmtud,
    packet_ceiling: Maximum,
    probe: Option<(Packet, pmtud::Probe)>,
}

/// Read-only proto metrics projected from one path's congestion state.
#[derive(Clone, Copy)]
pub struct Metrics<'a> {
    state: &'a State,
}

impl State {
    pub(in crate::conn) fn new(max_pmtu: Maximum) -> Self {
        let cc = reno::NewReno::new(Maximum::MIN.into());
        let pacer = pacer::Pacer::new(cc.window(), INITIAL_RTT, cc.mtu());
        Self {
            cc,
            pacer,
            pmtud: pmtud::Pmtud::new(Maximum::MIN),
            packet_ceiling: max_pmtu,
            probe: None,
        }
    }

    pub(in crate::conn) fn allows_send(&self, now: time::Instant, flight: u64) -> bool {
        self.cc.allows_send(flight) && self.pacer.allows_send(now)
    }

    pub(in crate::conn) fn has_window(&self, flight: u64) -> bool {
        self.cc.allows_send(flight)
    }

    pub(in crate::conn) fn deadline(&self, now: time::Instant) -> time::Instant {
        self.pacer.release_at().unwrap_or(now).max(now)
    }

    pub(in crate::conn) fn release(&self) -> Option<time::Instant> {
        self.pacer.release_at()
    }

    pub(in crate::conn) fn packet_sent(
        &mut self,
        bytes: u64,
        flight: bool,
        now: time::Instant,
        probe: Option<(Packet, pmtud::Probe)>,
    ) {
        if flight {
            self.pacer
                .packet_sent(bytes, now, self.cc.window(), self.cc.mtu());
        }
        if probe.is_some() {
            self.probe = probe;
        }
    }

    pub(in crate::conn) fn packet_acked(
        &mut self,
        bytes: u64,
        sent: time::Instant,
        flight: bool,
        number: Option<Packet>,
    ) {
        self.cc.packet_acked(bytes, sent, flight);
        if let Some(number) = number
            && let Some(probe) = self.take_probe(number)
        {
            self.pmtud.probe_acked();
            self.cc.set_mtu(probe.into());
        }
    }

    pub(in crate::conn) fn packets_lost(&mut self, latest: time::Instant, now: time::Instant) {
        self.cc.packets_lost(latest, now);
    }

    /// Returns the tracked PMTU probe exempt from congestion reduction.
    /// Its journal still accounts for flight.
    pub(in crate::conn) fn packet_lost(&mut self, number: Packet) -> Option<pmtud::Probe> {
        let probe = self.take_probe(number)?;
        self.pmtud.probe_lost(probe);
        Some(probe)
    }

    fn take_probe(&mut self, number: Packet) -> Option<pmtud::Probe> {
        let (tracked, probe) = self.probe?;
        if tracked != number {
            return None;
        }
        self.probe = None;
        Some(probe)
    }

    pub(in crate::conn) fn collapse(&mut self) {
        self.cc.collapse();
    }

    /// Completes one feedback txn after every ACK/loss mutation and
    /// RTT sample have committed. Expensive rate division occurs exactly once
    /// per feedback batch, never once per emitted packet.
    pub(in crate::conn) fn finish(&mut self, now: time::Instant, rtt: time::Duration) {
        self.pacer
            .reconfigure(now, self.cc.window(), rtt, self.cc.mtu());
    }

    pub(in crate::conn) fn set_peer_max(&mut self, max: u64) -> Result<(), conn::Error> {
        self.packet_ceiling = Maximum::new(u64::from(self.packet_ceiling.get()).min(max))
            .ok_or(conn::Error::TransportParameterMismatch)?;
        self.pmtud.start(self.packet_ceiling);
        Ok(())
    }

    pub(in crate::conn) fn bind_path(&mut self, peer: Peer) {
        if !peer.is_relayed() && peer.addr().ip().to_canonical().is_loopback() {
            self.pacer.set_burst(
                num::NonZero::<u64>::MIN.saturating_add(crate::conn::MAX_BATCH_PACKETS as u64 - 1),
            );
        }
    }

    pub(in crate::conn) fn restart_path(&mut self, peer: Option<Peer>) {
        *self = Self::new(self.packet_ceiling);
        self.pmtud = pmtud::Pmtud::new(self.packet_ceiling);
        if let Some(peer) = peer {
            self.bind_path(peer);
        }
    }

    pub const fn metrics(&self) -> Metrics<'_> {
        Metrics { state: self }
    }
}

impl Metrics<'_> {
    pub(in crate::conn) fn mtu(&self) -> num::NonZero<usize> {
        self.state.cc.size().into()
    }

    pub fn current_mtu(&self) -> u64 {
        self.state.cc.mtu()
    }

    pub(in crate::conn) fn next_probe(&self, ceiling: num::NonZero<u16>) -> Option<pmtud::Probe> {
        if self.state.probe.is_some() {
            return None;
        }
        self.state.pmtud.next_probe(self.state.cc.mtu(), ceiling)
    }

    pub(in crate::conn) const fn ceiling(&self) -> usize {
        self.state.packet_ceiling.get() as usize
    }

    pub const fn window(&self) -> u64 {
        self.state.cc.window()
    }
}

const _: () = assert!(std::mem::size_of::<Option<Packet>>() == 8);
const _: () = assert!(pmtud::MAX_PMTU <= usize::MAX as u64);
/// Caps the per-path cached-rate state paid by every connection.
const _: () = assert!(std::mem::size_of::<State>() <= 152);
