use super::permit::fit;
use crate::conn::output::transmit::{packet::emit, permit, stage};
use crate::conn::output::{control::encode, transmit};
use crate::conn::stream::state::{receive, transmit::log::journal};
use crate::conn::wire::packet::Sink;
use crate::wire::{packet, packet::kind, stream::Initiator};
use crate::{conn, stream};
use o3::depot::array;
use std::{net::SocketAddr, time};

pub(crate) fn fill<
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    S: Sink<RANGE>,
    const TARGETS: usize,
    const RANGE: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    sink: &mut S,
    active: &S::Destination,
    now: time::Instant,
    packets: usize,
    max_len: usize,
    targets: &mut [Option<SocketAddr>; TARGETS],
) -> Result<(), transmit::Error> {
    let pto = match stage::prepare(conn, now) {
        Ok(pto) => pto,
        Err(transmit::Admission::Timing(error)) => {
            return Err(transmit::Error::Timing(error));
        }
        Err(error) => return Err(transmit::Error::Admission(error.into_error())),
    };
    match conn.egress.lifecycle.state {
        conn::State::Draining | conn::State::Closed => return Ok(()),
        conn::State::Closing => {
            if conn.egress.lifecycle.deadline.is_none() {
                conn.try_terminal(now).map_err(transmit::Error::Timing)?;
            }
            if packets != 0 && conn.egress.lifecycle.close().is_some() {
                let mtu = max_len.min(conn.egress.cc.metrics().current_mtu() as usize);
                if let Some(max) =
                    permit::limit(&conn.egress.activity, conn.path.address.overhead(), mtu)
                {
                    let mut controls = array::Vec::<encode::Written, 0>::new();
                    let mut streams = array::Vec::<journal::Entry, 0>::new();
                    match emit::<
                        false,
                        0,
                        true,
                        false,
                        false,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        conn,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ) {
                        Ok(Some(_)) => {}
                        Ok(None) => {}
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            return Ok(());
        }
        conn::State::Handshaking | conn::State::Established => {}
    }
    let packets = match conn.handshake.keys.write() {
        Some(key) => key.limit(packets),
        None => packets,
    };
    if let Err(error) = conn
        .egress
        .derived
        .reconcile(&mut conn.path, &mut conn.control)
    {
        return Err(transmit::Admission::from(error).into());
    }
    let work = packets
        .min(conn::MAX_BATCH_PACKETS)
        .saturating_mul(conn::PACKET_CONTROL_CAPACITY);
    if let Err(error) = conn.control.reconcile(work) {
        return Err(transmit::Admission::from(error).into());
    }
    let control = permit::can_control(conn);
    let work = if control { work } else { 0 };
    if let Err(error) = receive::control::drain(&mut conn.streams.state, &mut conn.control, work) {
        return Err(transmit::Admission::from(error).into());
    }
    let last = conn.egress.activity.last_activity;
    let mut sent = false;
    let mtu = max_len.min(conn.egress.cc.metrics().current_mtu() as usize);
    let mut left = packets;
    let mut hs_done = false;
    let mut controls = array::Vec::<encode::Written, { conn::PACKET_CONTROL_CAPACITY }>::new();
    let mut streams = array::Vec::<journal::Entry, { conn::PACKET_STREAM_CAPACITY }>::new();

    let result: Result<bool, transmit::Admission> = 'fill: {
        let state = &mut conn.streams.state;
        if let Err(error) =
            state
                .transmit
                .snapshot(&mut conn.control, work, control, &mut state.local_initiated)
        {
            break 'fill Err(error.into());
        }
        if left != 0 && conn.egress.recovery.probe.allowance.is_armed() {
            let keys = &conn.handshake.keys;
            let count = match conn.egress.recovery.probe.epoch {
                Some(conn::Epoch::Initial) => match keys.long.initial() {
                    Some(key) => key.limit(left),
                    None => left,
                },
                Some(conn::Epoch::Handshake) => match keys.long.handshake() {
                    Some(key) => key.limit(left),
                    None => left,
                },
                Some(conn::Epoch::Application) if !keys.has_write() => match keys.long.early() {
                    Some(key) => key.limit(left),
                    None => left,
                },
                _ => left,
            };
            let floor = left - count;
            while left != floor && conn.egress.recovery.probe.allowance.is_armed() {
                let Some(epoch) = conn.egress.recovery.probe.epoch else {
                    break;
                };
                if !fit::can_probe(conn, epoch) {
                    break;
                }
                let Some(max) =
                    permit::limit(&conn.egress.activity, conn.path.address.overhead(), mtu)
                else {
                    break;
                };
                let emitted = match epoch {
                    conn::Epoch::Initial => emit::<
                        true,
                        { packet::LONG_INITIAL },
                        false,
                        true,
                        false,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        conn,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ),
                    conn::Epoch::Handshake => emit::<
                        true,
                        { packet::LONG_HANDSHAKE },
                        false,
                        true,
                        false,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        conn,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ),
                    conn::Epoch::Application if conn.handshake.keys.has_write() => emit::<
                        false,
                        0,
                        false,
                        true,
                        false,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        conn,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ),
                    conn::Epoch::Application => emit::<
                        true,
                        { packet::LONG_ZERO_RTT },
                        false,
                        true,
                        false,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        conn,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ),
                };
                match emitted {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(error) => break 'fill Err(error),
                }
                sent = true;
                left -= 1;
            }
            if left != 0 && left == floor {
                break 'fill Ok(true);
            }
        }

        if let Some(key) = conn.handshake.keys.long.initial() {
            let floor = left - key.limit(left);
            while left != floor {
                let Some(intent) =
                    permit::plan_crypto::<DOMAIN, B, TRACKED, kind::Initial>(conn, now)
                else {
                    break;
                };
                let Some(max) =
                    permit::limit(&conn.egress.activity, conn.path.address.overhead(), mtu)
                else {
                    break;
                };
                let emitted = match intent {
                    permit::CryptoIntent::AckOnly => emit::<
                        true,
                        { packet::LONG_INITIAL },
                        false,
                        false,
                        true,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        conn,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ),
                    permit::CryptoIntent::CongestionControlledPacket => emit::<
                        true,
                        { packet::LONG_INITIAL },
                        false,
                        false,
                        false,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        conn,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ),
                };
                match emitted {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(error) => break 'fill Err(error),
                }
                sent = true;
                left -= 1;
                conn.egress.lifecycle.sent_initial = true;
            }
            if left != 0 && left == floor {
                break 'fill Ok(true);
            }
        }

        if left != 0
            && !conn.handshake.keys.has_write()
            && let Some(key) = conn.handshake.keys.long.early()
        {
            let floor = left - key.limit(left);
            while left != floor && permit::can_send(conn, now) {
                let Some(max) =
                    permit::limit(&conn.egress.activity, conn.path.address.overhead(), mtu)
                else {
                    break;
                };
                match emit::<
                    true,
                    { packet::LONG_ZERO_RTT },
                    false,
                    false,
                    false,
                    false,
                    false,
                    DOMAIN,
                    B,
                    TRACKED,
                    _,
                    _,
                    _,
                    _,
                    RANGE,
                    TARGETS,
                    _,
                >(
                    conn,
                    sink,
                    &mut controls,
                    &mut streams,
                    active,
                    max,
                    now,
                    [],
                    [],
                    targets,
                ) {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(error) => break 'fill Err(error),
                }
                sent = true;
                left -= 1;
            }
            if left != 0 && left == floor {
                break 'fill Ok(true);
            }
        }

        if let Some(key) = conn.handshake.keys.long.handshake() {
            let floor = left - key.limit(left);
            while left != floor {
                let Some(intent) =
                    permit::plan_crypto::<DOMAIN, B, TRACKED, kind::Handshake>(conn, now)
                else {
                    break;
                };
                let Some(max) =
                    permit::limit(&conn.egress.activity, conn.path.address.overhead(), mtu)
                else {
                    break;
                };
                let emitted = match intent {
                    permit::CryptoIntent::AckOnly => emit::<
                        true,
                        { packet::LONG_HANDSHAKE },
                        false,
                        false,
                        true,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        conn,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ),
                    permit::CryptoIntent::CongestionControlledPacket => emit::<
                        true,
                        { packet::LONG_HANDSHAKE },
                        false,
                        false,
                        false,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        conn,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        max,
                        now,
                        [],
                        [],
                        targets,
                    ),
                };
                match emitted {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(error) => break 'fill Err(error),
                }
                sent = true;
                left -= 1;
            }
            if left != 0 && left == floor {
                break 'fill Ok(true);
            }
        }

        if conn.handshake.keys.has_write() {
            for _ in 0..4096u32 {
                if left == 0 {
                    break;
                }
                let Some(intent) = permit::plan_app(conn, now) else {
                    break;
                };
                if intent == permit::AppIntent::CongestionControlledDatagram {
                    break;
                }
                let Some(ceiling) =
                    permit::limit(&conn.egress.activity, conn.path.address.overhead(), mtu)
                else {
                    break;
                };
                let emitted = match intent {
                    permit::AppIntent::AckOnly => emit::<
                        false,
                        0,
                        false,
                        false,
                        true,
                        false,
                        false,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        _,
                        _,
                        _,
                        RANGE,
                        TARGETS,
                        _,
                    >(
                        conn,
                        sink,
                        &mut controls,
                        &mut streams,
                        active,
                        ceiling,
                        now,
                        [],
                        [],
                        targets,
                    ),
                    permit::AppIntent::CongestionControlledPacket => {
                        let Some(pn) = conn::Epoch::Application
                            .bind(&conn.egress.recovery.spaces)
                            .next()
                        else {
                            break;
                        };
                        emit::<
                            false,
                            0,
                            false,
                            false,
                            false,
                            false,
                            true,
                            DOMAIN,
                            B,
                            TRACKED,
                            _,
                            _,
                            _,
                            _,
                            RANGE,
                            TARGETS,
                            _,
                        >(
                            conn,
                            sink,
                            &mut controls,
                            &mut streams,
                            active,
                            ceiling,
                            now,
                            [],
                            [pn],
                            targets,
                        )
                    }
                    permit::AppIntent::CongestionControlledDatagram => break,
                };
                let (done, flight) = match emitted {
                    Ok(Some(outcome)) => outcome,
                    Ok(None) => break,
                    Err(error) => break 'fill Err(error),
                };
                sent = true;
                left -= 1;
                hs_done |= done;
                if intent == permit::AppIntent::CongestionControlledPacket && !flight {
                    break;
                }
            }

            let payload = conn.datagram_max_payload();
            while left != 0 {
                let Some(data) = conn.egress.datagrams.pending_datagrams.front() else {
                    break;
                };
                if match payload {
                    Some(max) => data.len() > max,
                    None => true,
                } {
                    conn.egress.datagrams.pop_front();
                    left -= 1;
                    continue;
                }
                if !permit::can_send(conn, now) || !permit::can_track(&conn.egress) {
                    break;
                }
                let Some(max) =
                    permit::limit(&conn.egress.activity, conn.path.address.overhead(), mtu)
                else {
                    break;
                };
                match emit::<
                    false,
                    0,
                    false,
                    false,
                    false,
                    true,
                    false,
                    DOMAIN,
                    B,
                    TRACKED,
                    _,
                    _,
                    _,
                    _,
                    RANGE,
                    TARGETS,
                    _,
                >(
                    conn,
                    sink,
                    &mut controls,
                    &mut streams,
                    active,
                    max,
                    now,
                    [],
                    [],
                    targets,
                ) {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(error) => break 'fill Err(error),
                }
                sent = true;
                left -= 1;
            }

            if left != 0
                && conn
                    .receive
                    .packet_numbers
                    .is_ack_ready::<kind::OneRtt>(now)
                && let Some(max) =
                    permit::limit(&conn.egress.activity, conn.path.address.overhead(), mtu)
            {
                match emit::<
                    false,
                    0,
                    false,
                    false,
                    true,
                    false,
                    false,
                    DOMAIN,
                    B,
                    TRACKED,
                    _,
                    _,
                    _,
                    _,
                    RANGE,
                    TARGETS,
                    _,
                >(
                    conn,
                    sink,
                    &mut controls,
                    &mut streams,
                    active,
                    max,
                    now,
                    [],
                    [],
                    targets,
                ) {
                    Ok(Some(_)) => {
                        sent = true;
                        left -= 1;
                    }
                    Ok(None) => {}
                    Err(error) => break 'fill Err(error),
                }
            }
            if left != 0
                && let Some(probe) = permit::next_probe(conn)
                && permit::can_send(conn, now)
                && let Some(max) =
                    permit::limit(&conn.egress.activity, conn.path.address.overhead(), max_len)
            {
                match emit::<
                    false,
                    0,
                    false,
                    false,
                    false,
                    false,
                    false,
                    DOMAIN,
                    B,
                    TRACKED,
                    _,
                    _,
                    _,
                    _,
                    RANGE,
                    TARGETS,
                    _,
                >(
                    conn,
                    sink,
                    &mut controls,
                    &mut streams,
                    active,
                    max,
                    now,
                    [probe],
                    [],
                    targets,
                ) {
                    Ok(Some(_)) => {
                        sent = true;
                    }
                    Ok(None) => {}
                    Err(error) => break 'fill Err(error),
                }
            }
        }
        break 'fill Ok(false);
    };

    if hs_done && matches!(conn.peer.local, Initiator::Server) {
        conn.discard(conn::Epoch::Handshake);
    }
    let timing = if sent {
        let changed = last != conn.egress.activity.last_activity;
        match conn
            .egress
            .try_prepare(&conn.handshake.keys, &conn.peer, now, changed, pto)
        {
            Ok(()) => Ok(()),
            Err(error) => Err(conn.fail_timing(error)),
        }
    } else {
        Ok(())
    };
    match (result, timing) {
        (Ok(drained), Ok(())) => {
            if drained {
                stage::exhaust(conn);
            }
            Ok(())
        }
        (Err(cause), Ok(())) => Err(transmit::Error::Admission(cause)),
        (Ok(_), Err(timing)) => Err(transmit::Error::Timing(timing)),
        (Err(cause), Err(timing)) => Err(transmit::Error::Finalize {
            admission: cause,
            timing,
        }),
    }
}
