use crate::conn::output::control::encode;
use crate::conn::output::transmit::permit;
use std::{num::NonZero, time};

use crate::conn::output::transmit::builder::ack;
use crate::conn::output::transmit::permit::{AppIntent, CryptoIntent};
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
            || !conn.streams.state.transmit.deliveries.has_room(1)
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
    if !journals.has_room_for(epoch, pn, 1)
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
    let Some(max) = permit::limit(
        &conn.protocol.egress.activity,
        conn.protocol.path.address.overhead(),
        conn.protocol.egress.cc.metrics().current_mtu() as usize,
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
            || conn.protocol.egress.recovery.packet_journals.has_room_for(
                K::EPOCH,
                K::EPOCH.bind(&conn.protocol.egress.recovery.spaces).next_pn,
                2,
            ))
    {
        return true;
    }
    let Some(max) = permit::limit(
        &conn.protocol.egress.activity,
        conn.protocol.path.address.overhead(),
        conn.protocol.egress.cc.metrics().current_mtu() as usize,
    ) else {
        return false;
    };
    let Some((number, limit, elicits)) = crypto::<K, false, DOMAIN, B, TRACKED>(conn, max) else {
        return false;
    };
    let limit = limit.get();
    let client = K::TYPE == packet::LONG_INITIAL && matches!(conn.peer.local, Initiator::Client);
    let ack = if client && limit <= conn::MAX_GENERATED_ACK_FRAME_BYTES {
        ack::encoded_len::<K, true>(&conn.receive.packet_numbers, now, limit)
    } else {
        ack::minimum::<K, true>(&conn.receive.packet_numbers, now)
    };
    if let Some(needed) = ack
        && needed <= limit
    {
        return !client
            || needed == limit
            || ((intent != CryptoIntent::AckOnly || permit::can_send(conn, now))
                && conn.protocol.egress.recovery.packet_journals.has_room_for(
                    K::EPOCH,
                    number.full(),
                    2,
                ));
    }
    intent == CryptoIntent::CongestionControlledPacket
        && elicits
        && conn
            .protocol
            .egress
            .recovery
            .packet_journals
            .has_room_for(K::EPOCH, number.full(), 2)
        && conn.protocol.handshake.crypto.can_write(K::EPOCH, limit)
}

pub(super) fn can_app<
    'd,
    const DUE: bool,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
>(
    conn: &conn::Machine<'d, DOMAIN, B, TRACKED>,
    now: time::Instant,
    intent: AppIntent,
) -> bool {
    let valid = conn.protocol.egress.activity.peer_address_validated;
    if valid && intent == AppIntent::AckOnly {
        return true;
    }
    let track = permit::can_track(&conn.protocol.egress);
    if valid && intent == AppIntent::CongestionControlledDatagram {
        return track;
    }
    let capacity = conn.protocol.egress.recovery.packet_journals.pools.budget();
    let controls = capacity.controls.get() != 0;
    let streams = capacity.streams.get() != 0
        && (conn.streams.state.transmit.deliveries.has_retry()
            || (conn.streams.state.transmit.deliveries.has_room(1)
                && conn
                    .streams
                    .state
                    .transmit
                    .has_work(&conn.protocol.control, permit::can_control(conn))));
    if valid && !conn.protocol.control.has_output() {
        return track
            && ((controls && conn.protocol.control.storage.has_sendable())
                || conn
                    .protocol
                    .handshake
                    .crypto
                    .has_sendable(conn::Epoch::Application)
                || streams);
    }
    let Some(number) = conn::Epoch::Application
        .bind(&conn.protocol.egress.recovery.spaces)
        .next()
    else {
        return false;
    };
    let Some(max) = permit::limit(
        &conn.protocol.egress.activity,
        conn.protocol.path.address.overhead(),
        conn.protocol.egress.cc.metrics().current_mtu() as usize,
    ) else {
        return false;
    };
    let (route, cid, max, _) = if intent == AppIntent::CongestionControlledPacket {
        conn.protocol
            .path
            .output_route(&conn.protocol.control, max, &number)
    } else {
        (
            path::OutputRoute::ACTIVE,
            conn.protocol.path.peer.id(),
            max,
            None,
        )
    };
    let width = Width::from_pn(number.encoding());
    let limit = builder::short_for(max, 1 + cid.len() + width.get(), width);
    if limit == 0 {
        return false;
    }
    if intent == AppIntent::AckOnly {
        return ack::minimum::<kind::OneRtt, DUE>(&conn.receive.packet_numbers, now)
            .is_some_and(|needed| needed <= limit);
    }
    if intent == AppIntent::CongestionControlledDatagram {
        return track
            && conn
                .protocol
                .egress
                .datagrams
                .pending_datagrams
                .front()
                .is_some_and(|data| data.len() < limit);
    }
    if route.path().is_some() {
        return track
            && controls
            && encode::fit::<{ control::PATH_RESPONSE }, false>(
                &conn.protocol.control,
                &conn.protocol.path,
                route,
                limit,
            )
            .or_else(|| {
                encode::fit::<{ control::PATH_CHALLENGE }, false>(
                    &conn.protocol.control,
                    &conn.protocol.path,
                    route,
                    limit,
                )
            })
            .unwrap_or(false);
    }
    if ack::minimum::<kind::OneRtt, false>(&conn.receive.packet_numbers, now)
        .is_some_and(|needed| needed <= limit)
    {
        return true;
    }
    track
        && ((controls
            && encode::fit::<{ control::PREFIX }, false>(
                &conn.protocol.control,
                &conn.protocol.path,
                route,
                limit,
            )
            .unwrap_or(false))
            || conn
                .protocol
                .handshake
                .crypto
                .can_write(conn::Epoch::Application, limit)
            || (controls
                && encode::fit::<{ control::PATH_RESPONSE }, true>(
                    &conn.protocol.control,
                    &conn.protocol.path,
                    route,
                    limit,
                )
                .or_else(|| {
                    encode::fit::<{ control::PATH_CHALLENGE }, true>(
                        &conn.protocol.control,
                        &conn.protocol.path,
                        route,
                        limit,
                    )
                })
                .or_else(|| {
                    encode::fit::<{ control::SUFFIX }, false>(
                        &conn.protocol.control,
                        &conn.protocol.path,
                        route,
                        limit,
                    )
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
        .is_sendable(&conn.protocol.path, &conn.protocol.control)
        || conn.protocol.control.can_probe()
        || conn.streams.state.receive.can_ctrl(&conn.protocol.control)
        || (!valid && permit::has_stream(conn))
    {
        return true;
    }
    (conn
        .receive
        .packet_numbers
        .is_ack_ready::<kind::OneRtt>(now)
        && can_app::<true, DOMAIN, B, TRACKED>(conn, now, AppIntent::AckOnly))
        || ((conn.protocol.control.storage.has_sendable()
            || conn
                .protocol
                .handshake
                .crypto
                .has_sendable(conn::Epoch::Application)
            || (valid && permit::has_stream(conn)))
            && can_app::<false, DOMAIN, B, TRACKED>(
                conn,
                now,
                AppIntent::CongestionControlledPacket,
            ))
        || (!conn.protocol.egress.datagrams.pending_datagrams.is_empty()
            && can_app::<false, DOMAIN, B, TRACKED>(
                conn,
                now,
                AppIntent::CongestionControlledDatagram,
            ))
        || permit::next_probe(conn).is_some_and(|probe| {
            permit::can_track(&conn.protocol.egress)
                && permit::limit(
                    &conn.protocol.egress.activity,
                    conn.protocol.path.address.overhead(),
                    probe.get(),
                )
                .is_some_and(|max| probe.get() <= max)
        })
}
