use std::{num::NonZero, time};

use crate::{
    conn::{
        self,
        output::transmit::{builder, packet::seals},
    },
    proto::recovery::{numbers, pmtud},
    stream,
    wire::{
        packet::{header, header::widths, kind, short},
        stream::Initiator,
    },
};
use builder::app::terminal;

pub(in crate::conn) mod fit;

#[inline]
pub(in crate::conn) fn earliest(
    first: Option<time::Instant>,
    second: Option<time::Instant>,
) -> Option<time::Instant> {
    match (first, second) {
        (Some(first), Some(second)) => Some(first.min(second)),
        (Some(deadline), None) | (None, Some(deadline)) => Some(deadline),
        (None, None) => None,
    }
}

/// Exact builder capability selected by the shared readiness projection.
/// ACK-only variants cannot append ack-eliciting frames. Required Initial
/// padding still participates in congestion control.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) enum CryptoIntent {
    AckOnly,
    CongestionControlledPacket,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(in crate::conn) enum AppIntent {
    AckOnly,
    CongestionControlledPacket,
    CongestionControlledDatagram,
}

/// One isolated pooled send's checked header and positive wire ceiling.
pub(in crate::conn) struct Admitted {
    phase: bool,
    number: numbers::Packet,
    limit: NonZero<usize>,
}

impl Admitted {
    pub(in crate::conn) fn into_parts(self) -> (bool, numbers::Packet, NonZero<usize>) {
        (self.phase, self.number, self.limit)
    }
}

pub(in crate::conn) enum Pooled {
    Ready(Admitted),
    Paced(time::Instant),
}

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    pub(in crate::conn) fn output_is_isolated(&self) -> bool {
        let conn = self;
        !conn.is_closing()
            && !conn.egress.derived.is_pending()
            && !conn.streams.state.receive.has_ctrl(&conn.control)
            && !conn.control.has_sendable()
            && conn.handshake.keys.has_write()
            && !conn.egress.recovery.probe.allowance.is_armed()
            && (!conn.handshake.crypto.has_sendable(conn::Epoch::Initial)
                && !conn.receive.packet_numbers.has_ack::<kind::Initial>())
            && (!conn.handshake.crypto.has_sendable(conn::Epoch::Handshake)
                && !conn.receive.packet_numbers.has_ack::<kind::Handshake>())
            && !conn.control.has_probe_work()
            && !conn.handshake.crypto.has_sendable(conn::Epoch::Application)
            && !conn.streams.state.transmit.deliveries.has_retry()
            && !conn
                .streams
                .state
                .transmit
                .has_work(&conn.control, self.output_can_stream_control())
            && self.output_next_probe().is_none()
    }

    pub(in crate::conn) fn output_next_probe(&self) -> Option<pmtud::Probe> {
        let conn = self;
        let metrics = conn.egress.cc.metrics();
        let remaining = metrics
            .window()
            .saturating_sub(conn.egress.recovery.packet_journals.flight());
        let ceiling = remaining.min(u64::from(conn.path.output_max_payload().get()));
        metrics.next_probe(NonZero::new(ceiling as u16)?)
    }

    pub(in crate::conn) fn output_can_track(&self) -> bool {
        can_track(&self.egress, &self.streams.state.transmit.deliveries)
    }

    /// Shares admission between direct publication and externally retained retries.
    pub(in crate::conn) fn output_pooled(
        &self,
        now: time::Instant,
        max: NonZero<usize>,
    ) -> Option<Pooled> {
        let conn = self;
        if !conn.egress.datagrams.pending_datagrams.is_empty() || !self.output_is_isolated() {
            return None;
        }
        let phase = conn.handshake.keys.write()?.is_key_phase();
        let number = conn::Epoch::Application
            .bind(&conn.egress.recovery.spaces)
            .next()?;
        if !self.output_can_track() {
            return None;
        }
        let normal = max
            .get()
            .min(conn.egress.cc.metrics().current_mtu() as usize)
            .min(usize::from(conn.path.output_max_payload().get()));
        let limit = NonZero::new(self.output_send_limit(normal)?)?;
        let flight = conn.egress.recovery.packet_journals.flight();
        if !conn.egress.cc.allows_send(now, flight) {
            if conn.egress.cc.has_window(flight) {
                return conn.egress.cc.release().map(Pooled::Paced);
            }
            return None;
        }
        Some(Pooled::Ready(Admitted {
            phase,
            number,
            limit,
        }))
    }

    pub(crate) fn output_retry_at(&self, now: time::Instant) -> Option<time::Instant> {
        if !self.streams.events.has_retry() {
            return None;
        }
        match self.output_pooled(now, NonZero::<usize>::MAX)? {
            Pooled::Ready(_) => Some(now),
            Pooled::Paced(due) => Some(due),
        }
    }

    /// Selects GSO only when exact byte ledgers predict a useful train.
    pub(crate) fn output_is_gso_ready(&self, bytes: usize, packets: usize) -> bool {
        let queue = &self.egress.datagrams.pending_datagrams;
        if packets <= 1 {
            return true;
        }
        if queue.is_empty() {
            let streams = &self.streams.state.transmit;
            let pn_len = conn::Epoch::Application
                .bind(&self.egress.recovery.spaces)
                .next()
                .map_or(usize::from(conn::MAX_PACKET_NUMBER_LEN), |number| {
                    usize::from(number.encoded_len())
                });
            let payload =
                bytes.saturating_sub(1 + self.path.peer.id().len() + pn_len + conn::TAG_LEN);
            return streams.deliveries.has_floor(payload, packets)
                || streams.map.pending() > bytes.saturating_mul(packets - 1);
        }
        self.egress.datagrams.bytes() > bytes.saturating_mul(packets - 1)
    }

    /// Returns an isolated DATAGRAM wire size safe for cross-connection GSO.
    pub(crate) fn output_gso_len(&self, now: time::Instant, max: usize) -> Option<usize> {
        let conn = self;
        if !self.output_is_isolated()
            || conn.receive.packet_numbers.has_ack::<kind::OneRtt>()
            || conn.control.has_probe_output()
            || !self.output_can_send(now)
        {
            return None;
        }
        let payload = conn.egress.datagrams.pending_datagrams.front()?.len();
        let number = conn::Epoch::Application
            .bind(&conn.egress.recovery.spaces)
            .next()?;
        let width = widths::Width::from_pn(number.encoding());
        let body = header::Payload::new(payload + 1, width).get();
        let packet = 1 + conn.path.peer.id().len() + width.get() + body + conn::TAG_LEN;
        let normal = max
            .min(conn.egress.cc.metrics().current_mtu() as usize)
            .min(usize::from(conn.path.output_max_payload().get()));
        let allowed = self.output_send_limit(normal)?;
        (packet <= allowed).then_some(packet)
    }

    pub(crate) fn output_can_send(&self, now: time::Instant) -> bool {
        let flight = self.egress.recovery.packet_journals.flight();
        self.output_amplification_credit() != 0 && self.egress.cc.allows_send(now, flight)
    }

    pub(in crate::conn::output::transmit) fn output_plan_crypto<
        K: numbers::AckSpace + seals::LongKind,
    >(
        &self,
        now: time::Instant,
    ) -> Option<CryptoIntent> {
        let conn = self;
        K::write_key(&conn.handshake.keys)?;
        let intent = if conn.handshake.crypto.has_sendable(K::EPOCH) && self.output_can_send(now) {
            CryptoIntent::CongestionControlledPacket
        } else if conn.receive.packet_numbers.is_ack_ready::<K>(now)
            && self.output_amplification_credit() != 0
        {
            CryptoIntent::AckOnly
        } else {
            return None;
        };
        fit::can_crypto::<K, DOMAIN, B, TRACKED>(self, now, intent).then_some(intent)
    }

    /// Projects one Application-space send from authoritative owner ledgers.
    /// Ordering preserves ACK coalescing when an in-flight packet may be sent,
    /// but falls back to a physically ACK-only packet when cwnd/pacing blocks.
    pub(in crate::conn) fn output_plan_one_rtt(&self, now: time::Instant) -> Option<AppIntent> {
        let conn = self;
        if !conn.handshake.keys.has_write() {
            return None;
        }
        let ack = conn
            .receive
            .packet_numbers
            .is_ack_ready::<kind::OneRtt>(now)
            && fit::can_app::<true, DOMAIN, B, TRACKED>(self, now, AppIntent::AckOnly);
        if ack && conn.control.has_probe_output() {
            return Some(AppIntent::AckOnly);
        }
        let can_send = self.output_can_send(now);
        let packet = conn.control.has_sendable()
            || conn.handshake.crypto.has_sendable(conn::Epoch::Application)
            || conn.streams.state.transmit.deliveries.has_retry()
            || conn.streams.state.transmit.has_snapshot();
        let intent = if can_send && packet {
            AppIntent::CongestionControlledPacket
        } else if can_send && !conn.egress.datagrams.pending_datagrams.is_empty() {
            AppIntent::CongestionControlledDatagram
        } else if ack {
            return Some(AppIntent::AckOnly);
        } else {
            return None;
        };
        fit::can_app::<true, DOMAIN, B, TRACKED>(self, now, intent).then_some(intent)
    }

    pub(crate) fn output_has_pending(&self) -> bool {
        let conn = self;
        if conn.is_closing() {
            return self.output_has_close();
        }
        if conn.egress.recovery.probe.allowance.is_armed() {
            return true;
        }
        if conn.handshake.keys.long.initial().is_some()
            && (conn.handshake.crypto.has_sendable(conn::Epoch::Initial)
                || conn.receive.packet_numbers.has_ack::<kind::Initial>())
        {
            return true;
        }
        if conn.handshake.keys.long.early().is_some()
            && !conn.handshake.keys.has_write()
            && self.output_has_stream()
        {
            return true;
        }
        if conn.handshake.keys.long.handshake().is_some()
            && (conn.handshake.crypto.has_sendable(conn::Epoch::Handshake)
                || conn.receive.packet_numbers.has_ack::<kind::Handshake>())
        {
            return true;
        }
        conn.handshake.keys.has_write()
            && (conn.receive.packet_numbers.has_ack::<kind::OneRtt>()
                || !conn.egress.datagrams.pending_datagrams.is_empty()
                || conn.egress.derived.is_pending()
                || conn.control.has_probe_work()
                || conn.streams.state.receive.has_ctrl(&conn.control)
                || !conn.control.is_empty()
                || conn.handshake.crypto.has_sendable(conn::Epoch::Application)
                || self.output_has_stream()
                || self.output_next_probe().is_some())
    }

    pub(crate) fn output_deadline(&self, now: time::Instant) -> Option<time::Instant> {
        let conn = self;
        if !self.output_has_pending() {
            return None;
        }
        if let Some(close) = conn.egress.lifecycle.close() {
            let max = self.output_send_limit(conn.egress.cc.metrics().current_mtu() as usize)?;
            let keys = &conn.handshake.keys;
            let (epoch, limit) = if let Some(write) = keys.write() {
                let epoch = conn::Epoch::Application;
                let number = epoch.bind(&conn.egress.recovery.spaces).next()?;
                let header = short::Ref::new(
                    conn.path.peer.id().as_ref_id(),
                    number.encoding(),
                    write.is_key_phase(),
                );
                let limit = NonZero::new(max.checked_sub(header.encoded_len() + conn::TAG_LEN)?)?;
                (epoch, limit)
            } else if keys.long.handshake().is_some() {
                let (_, limit, _) =
                    fit::crypto::<kind::Handshake, false, DOMAIN, B, TRACKED>(self, max)?;
                (conn::Epoch::Handshake, limit)
            } else {
                keys.long.initial()?;
                let (_, limit, _) =
                    fit::crypto::<kind::Initial, false, DOMAIN, B, TRACKED>(self, max)?;
                (conn::Epoch::Initial, limit)
            };
            terminal::admit(close, epoch, limit)?;
            return Some(now);
        }
        let amplify = self.output_amplification_credit() != 0;
        if conn.egress.recovery.probe.allowance.is_armed()
            && conn
                .egress
                .recovery
                .probe
                .epoch
                .is_some_and(|epoch| fit::can_probe(self, epoch))
        {
            return Some(now);
        }
        if amplify {
            let initial = conn.handshake.keys.long.initial().is_some()
                && conn.receive.packet_numbers.has_ack::<kind::Initial>()
                && fit::can_crypto::<kind::Initial, DOMAIN, B, TRACKED>(
                    self,
                    now,
                    CryptoIntent::AckOnly,
                );
            let hs = conn.handshake.keys.long.handshake().is_some()
                && conn.receive.packet_numbers.has_ack::<kind::Handshake>()
                && fit::can_crypto::<kind::Handshake, DOMAIN, B, TRACKED>(
                    self,
                    now,
                    CryptoIntent::AckOnly,
                );
            let app = conn.handshake.keys.has_write()
                && conn
                    .receive
                    .packet_numbers
                    .is_ack_ready::<kind::OneRtt>(now)
                && fit::can_app::<true, DOMAIN, B, TRACKED>(self, now, AppIntent::AckOnly);
            if initial || hs || app {
                return Some(now);
            }
        }
        let recovery = fit::timer_deadline(self);
        let ack_at = if conn.handshake.keys.has_write() && amplify {
            conn.receive.packet_numbers.ack_deadline().filter(|_| {
                fit::can_app::<false, DOMAIN, B, TRACKED>(self, now, AppIntent::AckOnly)
            })
        } else {
            None
        };
        if !self.output_has_output(now) {
            return earliest(recovery, ack_at);
        }
        let flight = conn.egress.recovery.packet_journals.flight();
        if !amplify || !conn.egress.cc.has_window(flight) {
            return earliest(recovery, ack_at);
        }
        earliest(Some(conn.egress.cc.deadline(now)), ack_at)
    }

    pub(in crate::conn) fn output_amplification_credit(&self) -> u64 {
        amplification_credit(&self.egress.activity, self.path.output_max_overhead())
    }

    pub(in crate::conn) fn output_send_limit(&self, request: usize) -> Option<usize> {
        send_limit(
            &self.egress.activity,
            self.path.output_max_overhead(),
            request,
        )
    }

    pub(in crate::conn) fn output_has_close(&self) -> bool {
        let conn = self;
        let keys = &conn.handshake.keys;
        conn.egress.lifecycle.close().is_some()
            && (keys.has_write()
                || keys.long.handshake().is_some()
                || keys.long.initial().is_some())
    }

    pub(in crate::conn) fn output_can_stream_control(&self) -> bool {
        self.peer.local != Initiator::Client
            || self.egress.lifecycle.state != conn::State::Handshaking
    }

    pub(in crate::conn) fn output_has_stream(&self) -> bool {
        let conn = self;
        conn.streams.state.transmit.deliveries.has_retry()
            || conn
                .streams
                .state
                .transmit
                .has_work(&conn.control, self.output_can_stream_control())
    }

    pub(in crate::conn) fn output_has_output(&self, now: time::Instant) -> bool {
        let conn = self;
        (conn.handshake.keys.long.initial().is_some()
            && (conn.handshake.crypto.has_sendable(conn::Epoch::Initial)
                || conn.receive.packet_numbers.has_ack::<kind::Initial>())
            && fit::can_crypto::<kind::Initial, DOMAIN, B, TRACKED>(
                self,
                now,
                CryptoIntent::CongestionControlledPacket,
            ))
            || (conn.handshake.keys.long.early().is_some()
                && !conn.handshake.keys.has_write()
                && self.output_has_stream()
                && self.output_can_track())
            || (conn.handshake.keys.long.handshake().is_some()
                && (conn.handshake.crypto.has_sendable(conn::Epoch::Handshake)
                    || conn.receive.packet_numbers.has_ack::<kind::Handshake>())
                && fit::can_crypto::<kind::Handshake, DOMAIN, B, TRACKED>(
                    self,
                    now,
                    CryptoIntent::CongestionControlledPacket,
                ))
            || (conn.handshake.keys.has_write()
                && (conn
                    .receive
                    .packet_numbers
                    .is_ack_ready::<kind::OneRtt>(now)
                    || !conn.egress.datagrams.pending_datagrams.is_empty()
                    || conn.egress.derived.is_sendable(&conn.path, &conn.control)
                    || conn.control.can_probe()
                    || conn.streams.state.receive.can_ctrl(&conn.control)
                    || conn.control.has_sendable()
                    || conn.handshake.crypto.has_sendable(conn::Epoch::Application)
                    || self.output_has_stream()
                    || self.output_next_probe().is_some())
                && fit::has_app(self, now))
    }

    pub(in crate::conn) fn reconcile_output(
        &mut self,
        now: time::Instant,
    ) -> Option<time::Instant> {
        if !self.streams.events.has_retry() {
            return None;
        }
        if self.is_closing() {
            self.streams.events.clear_retry();
            self.mark(conn::Effects::SCHEDULER);
            return None;
        }
        match self.output_pooled(now, NonZero::<usize>::MAX)? {
            Pooled::Paced(due) => return Some(due),
            Pooled::Ready(_) => {}
        }
        self.streams.events.clear_retry();
        self.streams.events.set_writable();
        self.mark(conn::Effects::NOTIFY | conn::Effects::SCHEDULER);
        None
    }
}

pub(super) fn can_track(
    egress: &crate::conn::output::Egress,
    groups: &crate::conn::stream::state::transmit::log::journal::Journal,
) -> bool {
    let pn = conn::Epoch::Application
        .bind(&egress.recovery.spaces)
        .next_pn;
    let journals = &egress.recovery.packet_journals;
    journals.has_room_for(conn::Epoch::Application, pn, 2)
        && journals.has_carriers(
            conn::PACKET_CONTROL_CAPACITY * 2,
            conn::PACKET_STREAM_CAPACITY * 2,
        )
        && (groups.has_retry() || groups.has_room(conn::PACKET_STREAM_CAPACITY * 2))
}

fn amplification_credit(activity: &crate::conn::output::Activity, overhead: usize) -> u64 {
    if activity.peer_address_validated {
        return u64::MAX;
    }
    activity
        .amp_credit()
        .min(activity.outer_credit().saturating_sub(overhead as u64))
}

pub(super) fn send_limit(
    activity: &crate::conn::output::Activity,
    overhead: usize,
    request: usize,
) -> Option<usize> {
    let credit = amplification_credit(activity, overhead);
    let ceiling = if credit < request as u64 {
        credit as usize
    } else {
        request
    };
    (ceiling != 0).then_some(ceiling)
}
