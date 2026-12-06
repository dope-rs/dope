use crate::conn::output::transmit;
use crate::conn::output::transmit::packet::sealed;
use crate::conn::output::transmit::permit::fit;
use crate::conn::output::transmit::{permit, stage};
use crate::conn::stream::state::receive::control;
use crate::conn::wire::packet;
use crate::proto::recovery::{numbers, pmtud};
use crate::wire::{
    packet::{LONG_HANDSHAKE, LONG_INITIAL, LONG_ZERO_RTT, kind},
    stream::Initiator,
};
use crate::{conn, stream};
use std::{net::SocketAddr, time};

pub(crate) fn fill<
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    S: packet::raw::Sink<RANGE>,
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
    match conn.protocol.egress.lifecycle.state {
        conn::State::Draining | conn::State::Closed => return Ok(()),
        conn::State::Closing => {
            if conn.protocol.egress.lifecycle.deadline.is_none() {
                conn.try_terminal(now).map_err(transmit::Error::Timing)?;
            }
            if packets != 0 && conn.protocol.egress.lifecycle.close().is_some() {
                let mtu = max_len.min(conn.protocol.egress.cc.metrics().current_mtu() as usize);
                if let Some(max) = permit::limit(
                    &conn.protocol.egress.activity,
                    conn.protocol.path.address.overhead(),
                    mtu,
                ) {
                    sealed::emit::<
                        false,
                        0,
                        true,
                        false,
                        false,
                        false,
                        0,
                        0,
                        _,
                        _,
                        _,
                        _,
                        _,
                        _,
                        0,
                        0,
                    >(conn, sink, active, targets, now, max, ([], []))?;
                }
            }
            return Ok(());
        }
        conn::State::Handshaking | conn::State::Established => {}
    }
    let packets = match conn.protocol.handshake.keys.write() {
        Some(key) => key.limit(packets),
        None => packets,
    };
    conn.protocol
        .egress
        .derived
        .reconcile(&mut conn.protocol.path, &mut conn.protocol.control)
        .map_err(transmit::Admission::from)?;
    let work = packets
        .min(conn::MAX_BATCH_PACKETS)
        .saturating_mul(conn::PACKET_CONTROL_CAPACITY);
    conn.protocol
        .control
        .reconcile(work)
        .map_err(transmit::Admission::from)?;
    let control = permit::can_control(conn);
    let work = if control { work } else { 0 };
    control::drain(&mut conn.streams.state, &mut conn.protocol.control, work)
        .map_err(transmit::Admission::from)?;
    let last = conn.protocol.egress.activity.last_activity;
    let mtu = max_len.min(conn.protocol.egress.cc.metrics().current_mtu() as usize);
    let mut batch = Batch::<DOMAIN, B, TRACKED, S, RANGE, TARGETS> {
        conn,
        active,
        targets,
        now,
        remaining: packets,
        sent: false,
        handshake_done: false,
    };
    let result = batch.transmit(sink, control, work, mtu, max_len);
    let conn = batch.conn;
    if batch.handshake_done && matches!(conn.peer.local, Initiator::Server) {
        conn.discard(conn::Epoch::Handshake);
    }
    let timing = if batch.sent {
        let changed = last != conn.protocol.egress.activity.last_activity;
        match conn.protocol.egress.try_prepare(
            &conn.protocol.handshake.keys,
            &conn.peer,
            now,
            changed,
            pto,
        ) {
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

struct Batch<
    'batch,
    'd,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    S: packet::raw::Sink<RANGE>,
    const RANGE: usize,
    const TARGETS: usize,
> {
    conn: &'batch mut conn::Machine<'d, DOMAIN, B, TRACKED>,
    active: &'batch S::Destination,
    targets: &'batch mut [Option<SocketAddr>; TARGETS],
    now: time::Instant,
    remaining: usize,
    sent: bool,
    handshake_done: bool,
}

impl<
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    S: packet::raw::Sink<RANGE>,
    const RANGE: usize,
    const TARGETS: usize,
> Batch<'_, '_, DOMAIN, B, TRACKED, S, RANGE, TARGETS>
{
    fn limit(&self, ceiling: usize) -> Option<usize> {
        permit::limit(
            &self.conn.protocol.egress.activity,
            self.conn.protocol.path.address.overhead(),
            ceiling,
        )
    }

    fn publish<
        const LONG: bool,
        const TYPE: u8,
        const PTO: bool,
        const ACK: bool,
        const DATAGRAM: bool,
        const P: usize,
        const N: usize,
    >(
        &mut self,
        sink: &mut S,
        max: usize,
        probes: [pmtud::Probe; P],
        chosen: [numbers::Packet; N],
    ) -> Result<Option<(bool, bool)>, transmit::Admission> {
        let emitted = sealed::emit::<
            LONG,
            TYPE,
            false,
            PTO,
            ACK,
            DATAGRAM,
            { conn::PACKET_CONTROL_CAPACITY },
            { conn::RECOVERY_STREAM_LIMIT },
            DOMAIN,
            B,
            TRACKED,
            S,
            RANGE,
            TARGETS,
            P,
            N,
        >(
            self.conn,
            sink,
            self.active,
            self.targets,
            self.now,
            max,
            (probes, chosen),
        )?;
        if emitted.is_some() {
            self.sent = true;
            if P == 0 {
                self.remaining -= 1;
            }
        }
        Ok(emitted)
    }

    fn probes(&mut self, sink: &mut S, mtu: usize) -> Result<bool, transmit::Admission> {
        let left = self.remaining;
        if left == 0
            || !self
                .conn
                .protocol
                .egress
                .recovery
                .probe
                .allowance
                .is_armed()
        {
            return Ok(false);
        }
        let keys = &self.conn.protocol.handshake.keys;
        let admitted = match self.conn.protocol.egress.recovery.probe.epoch {
            Some(conn::Epoch::Initial) => keys.long.initial().map(|key| key.limit(left)),
            Some(conn::Epoch::Handshake) => keys.long.handshake().map(|key| key.limit(left)),
            Some(conn::Epoch::Application) if !keys.has_write() => {
                keys.long.early().map(|key| key.limit(left))
            }
            _ => None,
        };
        let floor = left - admitted.unwrap_or(left);
        while self.remaining != floor
            && self
                .conn
                .protocol
                .egress
                .recovery
                .probe
                .allowance
                .is_armed()
        {
            let Some(epoch) = self.conn.protocol.egress.recovery.probe.epoch else {
                break;
            };
            if !fit::can_probe(self.conn, epoch) {
                break;
            }
            let Some(max) = self.limit(mtu) else {
                break;
            };
            let emitted = match epoch {
                conn::Epoch::Initial => {
                    self.publish::<true, LONG_INITIAL, true, false, false, 0, 0>(sink, max, [], [])
                }
                conn::Epoch::Handshake => self
                    .publish::<true, LONG_HANDSHAKE, true, false, false, 0, 0>(sink, max, [], []),
                conn::Epoch::Application if self.conn.protocol.handshake.keys.has_write() => {
                    self.publish::<false, 0, true, false, false, 0, 0>(sink, max, [], [])
                }
                conn::Epoch::Application => {
                    self.publish::<true, LONG_ZERO_RTT, true, false, false, 0, 0>(sink, max, [], [])
                }
            }?;
            if emitted.is_none() {
                break;
            }
        }
        Ok(floor != 0 && self.remaining == floor)
    }

    fn crypto<const TYPE: u8>(
        &mut self,
        sink: &mut S,
        mtu: usize,
    ) -> Result<bool, transmit::Admission> {
        let left = self.remaining;
        let keys = &self.conn.protocol.handshake.keys.long;
        let limit = if TYPE == LONG_INITIAL {
            keys.initial().map(|key| key.limit(left))
        } else {
            keys.handshake().map(|key| key.limit(left))
        };
        let Some(limit) = limit else {
            return Ok(false);
        };
        let floor = left - limit;
        while self.remaining != floor {
            let intent = if TYPE == LONG_INITIAL {
                permit::plan_crypto::<DOMAIN, B, TRACKED, kind::Initial>(self.conn, self.now)
            } else {
                permit::plan_crypto::<DOMAIN, B, TRACKED, kind::Handshake>(self.conn, self.now)
            };
            let Some(intent) = intent else {
                break;
            };
            let Some(max) = self.limit(mtu) else {
                break;
            };
            let emitted = match intent {
                permit::CryptoIntent::AckOnly => {
                    self.publish::<true, TYPE, false, true, false, 0, 0>(sink, max, [], [])
                }
                permit::CryptoIntent::CongestionControlledPacket => {
                    self.publish::<true, TYPE, false, false, false, 0, 0>(sink, max, [], [])
                }
            }?;
            if emitted.is_none() {
                break;
            }
            if TYPE == LONG_INITIAL {
                self.conn.protocol.egress.lifecycle.sent_initial = true;
            }
        }
        Ok(floor != 0 && self.remaining == floor)
    }

    fn early(&mut self, sink: &mut S, mtu: usize) -> Result<bool, transmit::Admission> {
        let left = self.remaining;
        if left == 0 || self.conn.protocol.handshake.keys.has_write() {
            return Ok(false);
        }
        let Some(key) = self.conn.protocol.handshake.keys.long.early() else {
            return Ok(false);
        };
        let floor = left - key.limit(left);
        while self.remaining != floor && permit::can_send(self.conn, self.now) {
            let Some(max) = self.limit(mtu) else {
                break;
            };
            if self
                .publish::<true, LONG_ZERO_RTT, false, false, false, 0, 0>(sink, max, [], [])?
                .is_none()
            {
                break;
            }
        }
        Ok(floor != 0 && self.remaining == floor)
    }

    fn transmit(
        &mut self,
        sink: &mut S,
        control: bool,
        work: usize,
        mtu: usize,
        max_len: usize,
    ) -> Result<bool, transmit::Admission> {
        let state = &mut self.conn.streams.state;
        state.transmit.snapshot(
            &mut self.conn.protocol.control,
            work,
            control,
            &state.local_initiated,
        )?;
        if self.probes(sink, mtu)?
            || self.crypto::<LONG_INITIAL>(sink, mtu)?
            || self.early(sink, mtu)?
            || self.crypto::<LONG_HANDSHAKE>(sink, mtu)?
        {
            return Ok(true);
        }
        if !self.conn.protocol.handshake.keys.has_write() {
            return Ok(false);
        }
        for _ in 0..4096u32 {
            if self.remaining == 0 {
                break;
            }
            let Some(intent) = permit::plan_app(self.conn, self.now) else {
                break;
            };
            if intent == permit::AppIntent::CongestionControlledDatagram {
                break;
            }
            let Some(max) = self.limit(mtu) else {
                break;
            };
            let emitted = match intent {
                permit::AppIntent::AckOnly => {
                    self.publish::<false, 0, false, true, false, 0, 0>(sink, max, [], [])
                }
                permit::AppIntent::CongestionControlledPacket => {
                    let Some(pn) = conn::Epoch::Application
                        .bind(&self.conn.protocol.egress.recovery.spaces)
                        .next()
                    else {
                        break;
                    };
                    self.publish::<false, 0, false, false, false, 0, 1>(sink, max, [], [pn])
                }
                permit::AppIntent::CongestionControlledDatagram => break,
            }?;
            let Some((done, flight)) = emitted else {
                break;
            };
            self.handshake_done |= done;
            if intent == permit::AppIntent::CongestionControlledPacket && !flight {
                break;
            }
        }
        let payload = self.conn.view().payload_max();
        while self.remaining != 0 {
            let Some(data) = self
                .conn
                .protocol
                .egress
                .datagrams
                .pending_datagrams
                .front()
            else {
                break;
            };
            if payload.is_none_or(|max| data.len() > max) {
                self.conn.protocol.egress.datagrams.pop_front();
                self.remaining -= 1;
                continue;
            }
            if !permit::can_send(self.conn, self.now)
                || !permit::can_track(&self.conn.protocol.egress)
            {
                break;
            }
            let Some(max) = self.limit(mtu) else {
                break;
            };
            if self
                .publish::<false, 0, false, false, true, 0, 0>(sink, max, [], [])?
                .is_none()
            {
                break;
            }
        }
        if self.remaining != 0
            && self
                .conn
                .receive
                .packet_numbers
                .is_ack_ready::<kind::OneRtt>(self.now)
            && let Some(max) = self.limit(mtu)
        {
            self.publish::<false, 0, false, true, false, 0, 0>(sink, max, [], [])?;
        }
        if self.remaining != 0
            && let Some(probe) = permit::next_probe(self.conn)
            && permit::can_send(self.conn, self.now)
            && let Some(max) = self.limit(max_len)
        {
            self.publish::<false, 0, false, false, false, 1, 0>(sink, max, [probe], [])?;
        }
        Ok(false)
    }
}
