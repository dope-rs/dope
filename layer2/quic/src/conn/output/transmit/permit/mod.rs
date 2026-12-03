use crate::conn::output;
use crate::wire::packet::header::Payload;
use std::{num::NonZero, time};

use crate::{
    conn::{
        self,
        output::transmit::{builder, packet::seals},
    },
    proto::recovery::{numbers, pmtud},
    stream,
    wire::{
        packet::{header::widths, kind, short},
        stream::Initiator,
    },
};
use builder::app::terminal;

pub(in crate::conn) mod fit;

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

pub(in crate::conn) fn is_isolated<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
) -> bool {
    !conn.is_closing()
        && !conn.egress.derived.is_pending()
        && !conn.streams.state.receive.has_ctrl(&conn.control)
        && !conn.control.storage.has_sendable()
        && conn.handshake.keys.has_write()
        && !conn.egress.recovery.probe.allowance.is_armed()
        && (!conn.handshake.crypto.has_sendable(conn::Epoch::Initial)
            && !conn.receive.packet_numbers.has_ack::<kind::Initial>())
        && (!conn.handshake.crypto.has_sendable(conn::Epoch::Handshake)
            && !conn.receive.packet_numbers.has_ack::<kind::Handshake>())
        && !conn.control.probe.has_work()
        && !conn.handshake.crypto.has_sendable(conn::Epoch::Application)
        && !conn.streams.state.transmit.deliveries.has_retry()
        && !conn
            .streams
            .state
            .transmit
            .has_work(&conn.control, can_control(conn))
        && next_probe(conn).is_none()
}

pub(in crate::conn) fn next_probe<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
) -> Option<pmtud::Probe> {
    let metrics = conn.egress.cc.metrics();
    let left = metrics
        .window()
        .saturating_sub(conn.egress.recovery.packet_journals.flight());
    let ceiling = left.min(u64::from(conn.path.address.max_payload().get()));
    metrics.next_probe(NonZero::new(ceiling as u16)?)
}

/// Shares admission between direct publication and externally retained retries.
pub(in crate::conn) fn pooled<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
    now: time::Instant,
    max: NonZero<usize>,
) -> Option<Pooled> {
    if !conn.egress.datagrams.pending_datagrams.is_empty() || !is_isolated(conn) {
        return None;
    }
    let phase = conn.handshake.keys.write()?.is_key_phase();
    let number = conn::Epoch::Application
        .bind(&conn.egress.recovery.spaces)
        .next()?;
    if !can_track(&conn.egress) {
        return None;
    }
    let normal = max
        .get()
        .min(conn.egress.cc.metrics().current_mtu() as usize)
        .min(usize::from(conn.path.address.max_payload().get()));
    let limit = NonZero::new(limit(
        &conn.egress.activity,
        conn.path.address.overhead(),
        normal,
    )?)?;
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

/// Selects GSO only when exact byte ledgers predict a useful train.
pub(crate) fn is_gso_ready<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
    bytes: usize,
    packets: usize,
) -> bool {
    let queue = &conn.egress.datagrams.pending_datagrams;
    if packets <= 1 {
        return true;
    }
    if queue.is_empty() {
        let streams = &conn.streams.state.transmit;
        let pn_len = conn::Epoch::Application
            .bind(&conn.egress.recovery.spaces)
            .next()
            .map_or(usize::from(conn::MAX_PACKET_NUMBER_LEN), |number| {
                usize::from(number.encoded_len())
            });
        let payload = bytes.saturating_sub(1 + conn.path.peer.id().len() + pn_len + conn::TAG_LEN);
        return streams.deliveries.has_floor(payload, packets)
            || streams.map.pending() > bytes.saturating_mul(packets - 1);
    }
    conn.egress.datagrams.bytes() > bytes.saturating_mul(packets - 1)
}

/// Returns an isolated DATAGRAM wire size safe for cross-connection GSO.
pub(crate) fn gso_len<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
    now: time::Instant,
    max: usize,
) -> Option<usize> {
    if !is_isolated(conn)
        || conn.receive.packet_numbers.has_ack::<kind::OneRtt>()
        || conn.control.has_output()
        || !can_send(conn, now)
    {
        return None;
    }
    let payload = conn.egress.datagrams.pending_datagrams.front()?.len();
    let number = conn::Epoch::Application
        .bind(&conn.egress.recovery.spaces)
        .next()?;
    let width = widths::Width::from_pn(number.encoding());
    let body = Payload::new(payload + 1, width).get();
    let packet = 1 + conn.path.peer.id().len() + width.get() + body + conn::TAG_LEN;
    let normal = max
        .min(conn.egress.cc.metrics().current_mtu() as usize)
        .min(usize::from(conn.path.address.max_payload().get()));
    let allowed = limit(&conn.egress.activity, conn.path.address.overhead(), normal)?;
    (packet <= allowed).then_some(packet)
}

pub(crate) fn can_send<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
    now: time::Instant,
) -> bool {
    let flight = conn.egress.recovery.packet_journals.flight();
    credit(&conn.egress.activity, conn.path.address.overhead()) != 0
        && conn.egress.cc.allows_send(now, flight)
}

pub(in crate::conn::output::transmit) fn plan_crypto<
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    K: numbers::AckSpace + seals::LongKind,
>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
    now: time::Instant,
) -> Option<CryptoIntent> {
    K::write_key(&conn.handshake.keys)?;
    let intent = if conn.handshake.crypto.has_sendable(K::EPOCH) && can_send(conn, now) {
        CryptoIntent::CongestionControlledPacket
    } else if conn.receive.packet_numbers.is_ack_ready::<K>(now)
        && credit(&conn.egress.activity, conn.path.address.overhead()) != 0
    {
        CryptoIntent::AckOnly
    } else {
        return None;
    };
    fit::can_crypto::<K, DOMAIN, B, TRACKED>(conn, now, intent).then_some(intent)
}

/// Projects one Application-space send from authoritative owner ledgers.
/// Ordering preserves ACK coalescing when an in-flight packet may be sent,
/// but falls back to a physically ACK-only packet when cwnd/pacing blocks.
pub(in crate::conn) fn plan_app<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
    now: time::Instant,
) -> Option<AppIntent> {
    if !conn.handshake.keys.has_write() {
        return None;
    }
    let ack = conn
        .receive
        .packet_numbers
        .is_ack_ready::<kind::OneRtt>(now)
        && fit::can_app::<true, DOMAIN, B, TRACKED>(conn, now, AppIntent::AckOnly);
    if ack && conn.control.has_output() {
        return Some(AppIntent::AckOnly);
    }
    let can_send = can_send(conn, now);
    let packet = conn.control.storage.has_sendable()
        || conn.handshake.crypto.has_sendable(conn::Epoch::Application)
        || conn.streams.state.transmit.deliveries.has_retry()
        || conn.streams.state.transmit.has_snapshot();
    if can_send {
        if packet
            && fit::can_app::<true, DOMAIN, B, TRACKED>(
                conn,
                now,
                AppIntent::CongestionControlledPacket,
            )
        {
            return Some(AppIntent::CongestionControlledPacket);
        }
        if !conn.egress.datagrams.pending_datagrams.is_empty()
            && fit::can_app::<true, DOMAIN, B, TRACKED>(
                conn,
                now,
                AppIntent::CongestionControlledDatagram,
            )
        {
            return Some(AppIntent::CongestionControlledDatagram);
        }
    }
    ack.then_some(AppIntent::AckOnly)
}

pub(crate) fn has_pending<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
) -> bool {
    if conn.is_closing() {
        let keys = &conn.handshake.keys;
        return conn.egress.lifecycle.close().is_some()
            && (keys.has_write()
                || keys.long.handshake().is_some()
                || keys.long.initial().is_some());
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
        && has_stream(conn)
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
            || conn.control.probe.has_work()
            || conn.streams.state.receive.has_ctrl(&conn.control)
            || !conn.control.storage.is_empty()
            || conn.handshake.crypto.has_sendable(conn::Epoch::Application)
            || has_stream(conn)
            || next_probe(conn).is_some())
}

pub(crate) fn deadline<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
    now: time::Instant,
) -> Option<time::Instant> {
    if !has_pending(conn) {
        return None;
    }
    if let Some(close) = conn.egress.lifecycle.close() {
        let max = limit(
            &conn.egress.activity,
            conn.path.address.overhead(),
            conn.egress.cc.metrics().current_mtu() as usize,
        )?;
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
                fit::crypto::<kind::Handshake, false, DOMAIN, B, TRACKED>(conn, max)?;
            (conn::Epoch::Handshake, limit)
        } else {
            keys.long.initial()?;
            let (_, limit, _) = fit::crypto::<kind::Initial, false, DOMAIN, B, TRACKED>(conn, max)?;
            (conn::Epoch::Initial, limit)
        };
        terminal::admit(close, epoch, limit)?;
        return Some(now);
    }
    let amplify = credit(&conn.egress.activity, conn.path.address.overhead()) != 0;
    if conn.egress.recovery.probe.allowance.is_armed()
        && conn
            .egress
            .recovery
            .probe
            .epoch
            .is_some_and(|epoch| fit::can_probe(conn, epoch))
    {
        return Some(now);
    }
    if amplify {
        let initial = conn.handshake.keys.long.initial().is_some()
            && conn.receive.packet_numbers.has_ack::<kind::Initial>()
            && fit::can_crypto::<kind::Initial, DOMAIN, B, TRACKED>(
                conn,
                now,
                CryptoIntent::AckOnly,
            );
        let hs = conn.handshake.keys.long.handshake().is_some()
            && conn.receive.packet_numbers.has_ack::<kind::Handshake>()
            && fit::can_crypto::<kind::Handshake, DOMAIN, B, TRACKED>(
                conn,
                now,
                CryptoIntent::AckOnly,
            );
        let app = conn.handshake.keys.has_write()
            && conn
                .receive
                .packet_numbers
                .is_ack_ready::<kind::OneRtt>(now)
            && fit::can_app::<true, DOMAIN, B, TRACKED>(conn, now, AppIntent::AckOnly);
        if initial || hs || app {
            return Some(now);
        }
    }
    let recovery = fit::timer_deadline(conn);
    let ack_at = if conn.handshake.keys.has_write() && amplify {
        conn.receive
            .packet_numbers
            .ack_deadline()
            .filter(|_| fit::can_app::<false, DOMAIN, B, TRACKED>(conn, now, AppIntent::AckOnly))
    } else {
        None
    };
    if !((conn.handshake.keys.long.initial().is_some()
        && (conn.handshake.crypto.has_sendable(conn::Epoch::Initial)
            || conn.receive.packet_numbers.has_ack::<kind::Initial>())
        && fit::can_crypto::<kind::Initial, DOMAIN, B, TRACKED>(
            conn,
            now,
            CryptoIntent::CongestionControlledPacket,
        ))
        || (conn.handshake.keys.long.early().is_some()
            && !conn.handshake.keys.has_write()
            && conn
                .streams
                .state
                .transmit
                .has_work(&conn.control, can_control(conn))
            && conn.streams.state.transmit.deliveries.has_room(1)
            && conn
                .egress
                .recovery
                .packet_journals
                .pools
                .budget()
                .streams
                .get()
                != 0
            && can_track(&conn.egress))
        || (conn.handshake.keys.long.handshake().is_some()
            && (conn.handshake.crypto.has_sendable(conn::Epoch::Handshake)
                || conn.receive.packet_numbers.has_ack::<kind::Handshake>())
            && fit::can_crypto::<kind::Handshake, DOMAIN, B, TRACKED>(
                conn,
                now,
                CryptoIntent::CongestionControlledPacket,
            ))
        || (conn.handshake.keys.has_write() && fit::has_app(conn, now)))
    {
        return earliest(recovery, ack_at);
    }
    let flight = conn.egress.recovery.packet_journals.flight();
    if !amplify || !conn.egress.cc.has_window(flight) {
        return earliest(recovery, ack_at);
    }
    earliest(Some(conn.egress.cc.deadline(now)), ack_at)
}

pub(in crate::conn) fn can_control<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
) -> bool {
    conn.peer.local != Initiator::Client || conn.egress.lifecycle.state != conn::State::Handshaking
}

pub(in crate::conn) fn has_stream<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
) -> bool {
    conn.streams.state.transmit.deliveries.has_retry()
        || conn
            .streams
            .state
            .transmit
            .has_work(&conn.control, can_control(conn))
}

pub(in crate::conn) fn reconcile<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    now: time::Instant,
) -> Option<time::Instant> {
    if !conn.streams.events.has_retry() {
        return None;
    }
    if conn.is_closing() {
        conn.streams.events.clear_retry();
        conn.mark(conn::Effects::SCHEDULER);
        return None;
    }
    match pooled(conn, now, NonZero::<usize>::MAX)? {
        Pooled::Paced(due) => return Some(due),
        Pooled::Ready(_) => {}
    }
    conn.streams.events.clear_retry();
    conn.streams.events.set_writable();
    conn.mark(conn::Effects::NOTIFY | conn::Effects::SCHEDULER);
    None
}

pub(super) fn can_track(egress: &output::Egress) -> bool {
    let pn = conn::Epoch::Application
        .bind(&egress.recovery.spaces)
        .next_pn;
    egress
        .recovery
        .packet_journals
        .has_room_for(conn::Epoch::Application, pn, 2)
}

fn credit(activity: &output::Activity, overhead: usize) -> u64 {
    if activity.peer_address_validated {
        return u64::MAX;
    }
    activity
        .amp_credit()
        .min(activity.outer_credit().saturating_sub(overhead as u64))
}

pub(super) fn limit(activity: &output::Activity, overhead: usize, request: usize) -> Option<usize> {
    let credit = credit(activity, overhead);
    let ceiling = if credit < request as u64 {
        credit as usize
    } else {
        request
    };
    (ceiling != 0).then_some(ceiling)
}
