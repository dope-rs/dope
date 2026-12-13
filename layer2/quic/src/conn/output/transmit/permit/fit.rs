use crate::conn::output::control::encode;
use crate::conn::output::transmit::permit;
use crate::conn::stream::state::transmit::log;
use std::{array, num::NonZero, time};

use crate::conn::output::transmit::permit::CryptoIntent;
use crate::{
    conn::{
        self,
        output::{
            control,
            transmit::{builder, packet::seals},
        },
        wire::{path, tls::ciphers},
    },
    proto::recovery::numbers,
    stream,
    wire::{
        packet::{self, header, header::widths::Width, kind},
        stream::Initiator,
    },
};

pub(in crate::conn) fn loss_deadline<
    'd,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
>(
    conn: &conn::Machine<'d, DOMAIN, B, TRACKED>,
) -> Option<time::Instant> {
    let timer = &conn.protocol.egress.recovery.timer;
    let loss = timer.loss?;
    if timer.pto_epoch.is_none_or(|epoch| can_probe(conn, epoch)) {
        Some(loss)
    } else {
        None
    }
}

pub(in crate::conn) fn timer_deadline<
    'd,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
>(
    conn: &conn::Machine<'d, DOMAIN, B, TRACKED>,
) -> Option<time::Instant> {
    if matches!(
        conn.protocol.egress.lifecycle.state,
        conn::State::Closing | conn::State::Draining
    ) {
        return conn.protocol.egress.lifecycle.deadline;
    }
    super::earliest(
        super::earliest(
            loss_deadline(conn),
            conn.protocol.egress.recovery.timer.idle,
        ),
        conn.protocol.egress.lifecycle.deadline,
    )
}

/// Admits one long-header packet from this exact connection observation.
pub(in crate::conn::output::transmit) fn crypto<
    'd,
    K: seals::LongKind,
    const PTO: bool,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
>(
    conn: &conn::Machine<'d, DOMAIN, B, TRACKED>,
    max: usize,
) -> Option<(numbers::Packet, NonZero<usize>, bool)> {
    let elicits = K::TYPE != packet::LONG_INITIAL || max >= conn::MIN_INITIAL_LEN;
    if !elicits && matches!(conn.peer.local, Initiator::Client) {
        return None;
    }
    if K::TYPE == packet::LONG_ZERO_RTT
        && !PTO
        && (!permit::can_track(&conn.protocol.egress)
            || conn
                .protocol
                .egress
                .recovery
                .packet_journals
                .pools
                .budget()
                .streams
                .get()
                == 0)
    {
        return None;
    }
    let number = K::EPOCH
        .bind(&conn.protocol.egress.recovery.spaces)
        .next()?;
    let limit = builder::limit_for::<K>(&conn.protocol.path, max, number.encoded_len());
    let limit = NonZero::new(limit)?;
    if limit.get() < header::Payload::new(1, Width::from_pn(number.encoding())).get() {
        return None;
    }
    Some((number, limit, elicits))
}

pub(super) fn can_early<const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
) -> bool {
    let egress = &conn.protocol.egress;
    let address = &conn.protocol.path.address;
    let mtu = egress
        .cc
        .metrics()
        .mtu()
        .get()
        .min(usize::from(address.max_payload().get()));
    let Some(max) = egress.activity.limit(address, mtu) else {
        return false;
    };
    let Some((_, limit, _)) = crypto::<kind::ZeroRtt, false, _, _, _>(conn, max) else {
        return false;
    };
    let streams = &conn.streams.state.transmit;
    (streams.deliveries.has_room(1)
        && streams.has_work(&conn.protocol.control, permit::can_control(conn)))
        || log::fits(&streams.deliveries, limit.get())
}

pub(in crate::conn) fn can_probe<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'d, DOMAIN, B, TRACKED>,
    epoch: conn::Epoch,
) -> bool {
    if matches!(
        conn.protocol.egress.lifecycle.state,
        conn::State::Closing | conn::State::Draining
    ) {
        return false;
    }
    let pn = epoch.bind(&conn.protocol.egress.recovery.spaces).next_pn;
    let journals = &conn.protocol.egress.recovery.packet_journals;
    if !journals.can_append(epoch, pn, 0)
        || (epoch == conn::Epoch::Application
            && !journals
                .pools
                .has_room(conn::PACKET_CONTROL_CAPACITY, conn::RECOVERY_STREAM_LIMIT))
    {
        return false;
    }
    if conn.protocol.egress.activity.peer_address_validated && epoch != conn::Epoch::Initial {
        return true;
    }
    let egress = &conn.protocol.egress;
    let Some(max) = egress.activity.limit(
        &conn.protocol.path.address,
        egress.cc.metrics().current_mtu() as usize,
    ) else {
        return false;
    };
    match epoch {
        conn::Epoch::Initial => {
            <kind::Initial as seals::LongKind>::write_key(&conn.protocol.handshake.keys).is_some()
                && matches!(
                    crypto::<kind::Initial, false, DOMAIN, B, TRACKED>(conn, max),
                    Some((_, _, true))
                )
        }
        conn::Epoch::Handshake => {
            <kind::Handshake as seals::LongKind>::write_key(&conn.protocol.handshake.keys).is_some()
                && crypto::<kind::Handshake, false, DOMAIN, B, TRACKED>(conn, max).is_some()
        }
        conn::Epoch::Application => {
            conn.protocol.handshake.keys.has_write()
                && epoch
                    .bind(&conn.protocol.egress.recovery.spaces)
                    .next()
                    .is_some_and(|number| {
                        let width = Width::from_pn(number.encoding());
                        builder::short_for(
                            max,
                            1 + conn.protocol.path.peer.id().len() + width.get(),
                            width,
                        ) != 0
                    })
        }
    }
}

pub(super) fn can_flush<
    K: numbers::AckSpace + seals::LongKind,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
>(
    conn: &conn::Machine<'_, DOMAIN, B, TRACKED>,
    now: time::Instant,
    intent: CryptoIntent,
) -> bool {
    let Some(key) = K::write_key(&conn.protocol.handshake.keys) else {
        return false;
    };
    let pending = match intent {
        CryptoIntent::AckOnly => conn.receive.packet_numbers.has_ack::<K>(),
        CryptoIntent::CongestionControlledPacket => {
            permit::has_crypto::<K, DOMAIN, B, TRACKED>(conn)
        }
    };
    pending && can_crypto(conn, key, now, intent)
}

pub(super) fn can_crypto<
    'd,
    K: numbers::AckSpace + seals::LongKind,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
>(
    conn: &conn::Machine<'d, DOMAIN, B, TRACKED>,
    _key: &ciphers::LongWrite<K>,
    now: time::Instant,
    intent: CryptoIntent,
) -> bool {
    if K::TYPE != packet::LONG_INITIAL
        && conn.protocol.egress.activity.peer_address_validated
        && (intent == CryptoIntent::AckOnly
            || conn.protocol.egress.recovery.packet_journals.can_append(
                K::EPOCH,
                K::EPOCH.bind(&conn.protocol.egress.recovery.spaces).next_pn,
                1,
            ))
    {
        return true;
    }
    let egress = &conn.protocol.egress;
    let Some(max) = egress.activity.limit(
        &conn.protocol.path.address,
        egress.cc.metrics().current_mtu() as usize,
    ) else {
        return false;
    };
    let Some((number, limit, elicits)) = crypto::<K, false, DOMAIN, B, TRACKED>(conn, max) else {
        return false;
    };
    let limit = limit.get();
    let client = K::TYPE == packet::LONG_INITIAL && matches!(conn.peer.local, Initiator::Client);
    if let Some((ack, spare, _)) = conn
        .receive
        .packet_numbers
        .ack_intent::<K, true>(now, limit)
    {
        return !client
            || spare == 0
            || ((intent != CryptoIntent::AckOnly || permit::can_send(conn, now))
                && conn.protocol.egress.recovery.packet_journals.can_append(
                    K::EPOCH,
                    number.full(),
                    1,
                ))
            || ack.additional.is_full(spare);
    }
    intent == CryptoIntent::CongestionControlledPacket
        && elicits
        && conn
            .protocol
            .egress
            .recovery
            .packet_journals
            .can_append(K::EPOCH, number.full(), 1)
        && conn.protocol.handshake.crypto.can_write(K::EPOCH, limit)
}

pub(super) const ACK: u8 = 0;
pub(super) const PACKET: u8 = 1;
pub(super) const DATAGRAM: u8 = 2;

pub(super) fn can_app<
    'd,
    const INTENT: u8,
    const DUE: bool,
    const ACTIVE_ONLY: bool,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
>(
    conn: &conn::Machine<'d, DOMAIN, B, TRACKED>,
    now: time::Instant,
) -> bool {
    const { assert!(matches!(INTENT, ACK | PACKET | DATAGRAM)) };
    let protocol = &conn.protocol;
    let path = &protocol.path;
    let control = &protocol.control;
    let egress = &protocol.egress;
    let numbers = &conn.receive.packet_numbers;
    if INTENT == ACK && DUE && !numbers.is_ack_ready::<kind::OneRtt>(now) {
        return false;
    }
    let valid = egress.activity.peer_address_validated;
    if valid && INTENT != PACKET {
        return true;
    }
    let track = INTENT == PACKET && permit::can_track(egress);
    let (controls, streams) = if INTENT == PACKET {
        let capacity = egress.recovery.packet_journals.pools.budget();
        let controls = capacity.controls.get() != 0;
        let streams = capacity.streams.get() != 0
            && (conn.streams.state.transmit.deliveries.has_retry()
                || (conn.streams.state.transmit.deliveries.has_room(1)
                    && conn
                        .streams
                        .state
                        .transmit
                        .has_work(control, permit::can_control(conn))));
        (controls, streams)
    } else {
        (false, false)
    };
    if INTENT == PACKET && valid && (ACTIVE_ONLY || !control.has_output()) {
        return track
            && ((controls && control.storage.has_sendable())
                || protocol
                    .handshake
                    .crypto
                    .has_sendable(conn::Epoch::Application)
                || streams);
    }
    let Some(number) = conn::Epoch::Application
        .bind(&egress.recovery.spaces)
        .next()
    else {
        return false;
    };
    let Some(max) = egress
        .activity
        .limit(&path.address, egress.cc.metrics().current_mtu() as usize)
    else {
        return false;
    };
    let (route, cid, max, _) = match INTENT {
        PACKET if ACTIVE_ONLY => path.output_route::<false, 0>(control, max, &[]),
        PACKET => path.output_route::<false, 1>(control, max, array::from_ref(&number)),
        _ => (path::OutputRoute::ACTIVE, path.peer.id(), max, None),
    };
    let width = Width::from_pn(number.encoding());
    let limit = builder::short_for(max, 1 + cid.len() + width.get(), width);
    if limit == 0 {
        return false;
    }
    if INTENT == DATAGRAM {
        return egress
            .datagrams
            .pending_datagrams
            .front()
            .is_some_and(|data| data.len() < limit);
    }
    if route.path().is_some() {
        return track
            && controls
            && encode::fit::<{ control::PATH_RESPONSE }, false>(control, path, route, limit)
                .or_else(|| {
                    encode::fit::<{ control::PATH_CHALLENGE }, false>(control, path, route, limit)
                })
                .unwrap_or(false);
    }
    let ack = numbers
        .ack_intent::<kind::OneRtt, false>(now, limit)
        .is_some();
    if INTENT == ACK || ack {
        return ack;
    }
    track
        && ((controls
            && encode::fit::<{ control::PREFIX }, false>(control, path, route, limit)
                .unwrap_or(false))
            || protocol
                .handshake
                .crypto
                .can_write(conn::Epoch::Application, limit)
            || (controls
                && encode::fit::<{ control::PATH_RESPONSE }, true>(control, path, route, limit)
                    .or_else(|| {
                        encode::fit::<{ control::PATH_CHALLENGE }, true>(
                            control, path, route, limit,
                        )
                    })
                    .or_else(|| {
                        encode::fit::<{ control::SUFFIX }, false>(control, path, route, limit)
                    })
                    .unwrap_or(false))
            || (valid && streams))
}

/// A batch materializes finite dirty work before encoding; runtime output
/// reconciliation then projects the admitted records even if nothing was sent.
pub(super) fn has_app<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &conn::Machine<'d, DOMAIN, B, TRACKED>,
    now: time::Instant,
) -> bool {
    let valid = conn.protocol.egress.activity.peer_address_validated;
    if conn
        .protocol
        .egress
        .derived
        .is_sendable(&conn.protocol.path, &conn.protocol.control, valid)
        || conn.protocol.control.can_probe()
        || conn.streams.state.receive.can_ctrl(&conn.protocol.control)
        || (!valid && permit::has_stream(conn))
    {
        return true;
    }
    ((conn.protocol.control.storage.has_sendable()
        || conn
            .protocol
            .handshake
            .crypto
            .has_sendable(conn::Epoch::Application)
        || (valid && permit::has_stream(conn)))
        && can_app::<PACKET, false, false, _, _, _>(conn, now))
        || (!conn.protocol.egress.datagrams.pending_datagrams.is_empty()
            && permit::can_track(&conn.protocol.egress)
            && can_app::<DATAGRAM, false, false, _, _, _>(conn, now))
        || permit::next_probe(conn).is_some_and(|probe| {
            permit::can_track(&conn.protocol.egress)
                && conn
                    .protocol
                    .egress
                    .activity
                    .limit(&conn.protocol.path.address, probe.get())
                    .is_some_and(|max| probe.get() <= max)
        })
}
