use crate::conn::output::transmit::permit::fit;
use crate::conn::output::transmit::{packet::emit, permit, stage};
use crate::conn::output::{control::encode, transmit};
use crate::conn::stream::state::{receive::control, transmit::log::journal};
use crate::conn::wire::packet;
use crate::proto::recovery::{numbers, pmtud};
use crate::wire::{
    packet::{LONG_HANDSHAKE, LONG_INITIAL, LONG_ZERO_RTT, kind},
    stream::Initiator,
};
use crate::{conn, stream};
use o3::depot::array;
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
                    emit::<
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
                    )?;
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
    conn.egress
        .derived
        .reconcile(&mut conn.path, &mut conn.control)
        .map_err(transmit::Admission::from)?;
    let work = packets
        .min(conn::MAX_BATCH_PACKETS)
        .saturating_mul(conn::PACKET_CONTROL_CAPACITY);
    conn.control
        .reconcile(work)
        .map_err(transmit::Admission::from)?;
    let control = permit::can_control(conn);
    let work = if control { work } else { 0 };
    control::drain(&mut conn.streams.state, &mut conn.control, work)
        .map_err(transmit::Admission::from)?;
    let last = conn.egress.activity.last_activity;
    let mtu = max_len.min(conn.egress.cc.metrics().current_mtu() as usize);
    let mut batch = Batch::<DOMAIN, B, TRACKED, S, RANGE, TARGETS> {
        conn,
        sink,
        active,
        targets,
        now,
        controls: array::Vec::new(),
        streams: array::Vec::new(),
        progress: Progress {
            remaining: packets,
            sent: false,
            handshake_done: false,
        },
    };
    let result = batch.transmit(control, work, mtu, max_len);
    let conn = batch.conn;
    if batch.progress.handshake_done && matches!(conn.peer.local, Initiator::Server) {
        conn.discard(conn::Epoch::Handshake);
    }
    let timing = if batch.progress.sent {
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

struct Progress {
    remaining: usize,
    sent: bool,
    handshake_done: bool,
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
    sink: &'batch mut S,
    active: &'batch S::Destination,
    targets: &'batch mut [Option<SocketAddr>; TARGETS],
    now: time::Instant,
    controls: array::Vec<encode::Written, { conn::PACKET_CONTROL_CAPACITY }>,
    streams: array::Vec<journal::Entry, { conn::RECOVERY_STREAM_LIMIT }>,
    progress: Progress,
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
            &self.conn.egress.activity,
            self.conn.path.address.overhead(),
            ceiling,
        )
    }

    fn publish<
        const LONG: bool,
        const TYPE: u8,
        const PTO: bool,
        const ACK: bool,
        const DATAGRAM: bool,
        const INSPECT: bool,
        const P: usize,
        const N: usize,
    >(
        &mut self,
        max: usize,
        probes: [pmtud::Probe; P],
        chosen: [numbers::Packet; N],
    ) -> Result<Option<(bool, bool)>, transmit::Admission> {
        let emitted = emit::<
            LONG,
            TYPE,
            false,
            PTO,
            ACK,
            DATAGRAM,
            INSPECT,
            DOMAIN,
            B,
            TRACKED,
            _,
            _,
            P,
            N,
            RANGE,
            TARGETS,
            S,
        >(
            self.conn,
            self.sink,
            &mut self.controls,
            &mut self.streams,
            self.active,
            max,
            self.now,
            probes,
            chosen,
            self.targets,
        )?;
        if emitted.is_some() {
            self.progress.sent = true;
            if P == 0 {
                self.progress.remaining -= 1;
            }
        }
        Ok(emitted)
    }

    fn probes(&mut self, mtu: usize) -> Result<bool, transmit::Admission> {
        let left = self.progress.remaining;
        if left == 0 || !self.conn.egress.recovery.probe.allowance.is_armed() {
            return Ok(false);
        }
        let keys = &self.conn.handshake.keys;
        let admitted = match self.conn.egress.recovery.probe.epoch {
            Some(conn::Epoch::Initial) => keys.long.initial().map(|key| key.limit(left)),
            Some(conn::Epoch::Handshake) => keys.long.handshake().map(|key| key.limit(left)),
            Some(conn::Epoch::Application) if !keys.has_write() => {
                keys.long.early().map(|key| key.limit(left))
            }
            _ => None,
        };
        let floor = left - admitted.unwrap_or(left);
        while self.progress.remaining != floor
            && self.conn.egress.recovery.probe.allowance.is_armed()
        {
            let Some(epoch) = self.conn.egress.recovery.probe.epoch else {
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
                    self.publish::<true, LONG_INITIAL, true, false, false, false, 0, 0>(max, [], [])
                }
                conn::Epoch::Handshake => self
                    .publish::<true, LONG_HANDSHAKE, true, false, false, false, 0, 0>(max, [], []),
                conn::Epoch::Application if self.conn.handshake.keys.has_write() => {
                    self.publish::<false, 0, true, false, false, false, 0, 0>(max, [], [])
                }
                conn::Epoch::Application => self
                    .publish::<true, LONG_ZERO_RTT, true, false, false, false, 0, 0>(max, [], []),
            }?;
            if emitted.is_none() {
                break;
            }
        }
        Ok(floor != 0 && self.progress.remaining == floor)
    }

    fn crypto<const TYPE: u8>(&mut self, mtu: usize) -> Result<bool, transmit::Admission> {
        let left = self.progress.remaining;
        let keys = &self.conn.handshake.keys.long;
        let limit = if TYPE == LONG_INITIAL {
            keys.initial().map(|key| key.limit(left))
        } else {
            keys.handshake().map(|key| key.limit(left))
        };
        let Some(limit) = limit else {
            return Ok(false);
        };
        let floor = left - limit;
        while self.progress.remaining != floor {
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
                    self.publish::<true, TYPE, false, true, false, false, 0, 0>(max, [], [])
                }
                permit::CryptoIntent::CongestionControlledPacket => {
                    self.publish::<true, TYPE, false, false, false, false, 0, 0>(max, [], [])
                }
            }?;
            if emitted.is_none() {
                break;
            }
            if TYPE == LONG_INITIAL {
                self.conn.egress.lifecycle.sent_initial = true;
            }
        }
        Ok(floor != 0 && self.progress.remaining == floor)
    }

    fn early(&mut self, mtu: usize) -> Result<bool, transmit::Admission> {
        let left = self.progress.remaining;
        if left == 0 || self.conn.handshake.keys.has_write() {
            return Ok(false);
        }
        let Some(key) = self.conn.handshake.keys.long.early() else {
            return Ok(false);
        };
        let floor = left - key.limit(left);
        while self.progress.remaining != floor && permit::can_send(self.conn, self.now) {
            let Some(max) = self.limit(mtu) else {
                break;
            };
            if self
                .publish::<true, LONG_ZERO_RTT, false, false, false, false, 0, 0>(max, [], [])?
                .is_none()
            {
                break;
            }
        }
        Ok(floor != 0 && self.progress.remaining == floor)
    }

    fn transmit(
        &mut self,
        control: bool,
        work: usize,
        mtu: usize,
        max_len: usize,
    ) -> Result<bool, transmit::Admission> {
        let state = &mut self.conn.streams.state;
        state.transmit.snapshot(
            &mut self.conn.control,
            work,
            control,
            &mut state.local_initiated,
        )?;
        if self.probes(mtu)?
            || self.crypto::<LONG_INITIAL>(mtu)?
            || self.early(mtu)?
            || self.crypto::<LONG_HANDSHAKE>(mtu)?
        {
            return Ok(true);
        }
        if !self.conn.handshake.keys.has_write() {
            return Ok(false);
        }
        for _ in 0..4096u32 {
            if self.progress.remaining == 0 {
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
                    self.publish::<false, 0, false, true, false, false, 0, 0>(max, [], [])
                }
                permit::AppIntent::CongestionControlledPacket => {
                    let Some(pn) = conn::Epoch::Application
                        .bind(&self.conn.egress.recovery.spaces)
                        .next()
                    else {
                        break;
                    };
                    self.publish::<false, 0, false, false, false, true, 0, 1>(max, [], [pn])
                }
                permit::AppIntent::CongestionControlledDatagram => break,
            }?;
            let Some((done, flight)) = emitted else {
                break;
            };
            self.progress.handshake_done |= done;
            if intent == permit::AppIntent::CongestionControlledPacket && !flight {
                break;
            }
        }
        let payload = self.conn.view().payload_max();
        while self.progress.remaining != 0 {
            let Some(data) = self.conn.egress.datagrams.pending_datagrams.front() else {
                break;
            };
            if payload.is_none_or(|max| data.len() > max) {
                self.conn.egress.datagrams.pop_front();
                self.progress.remaining -= 1;
                continue;
            }
            if !permit::can_send(self.conn, self.now) || !permit::can_track(&self.conn.egress) {
                break;
            }
            let Some(max) = self.limit(mtu) else {
                break;
            };
            if self
                .publish::<false, 0, false, false, true, false, 0, 0>(max, [], [])?
                .is_none()
            {
                break;
            }
        }
        if self.progress.remaining != 0
            && self
                .conn
                .receive
                .packet_numbers
                .is_ack_ready::<kind::OneRtt>(self.now)
            && let Some(max) = self.limit(mtu)
        {
            self.publish::<false, 0, false, true, false, false, 0, 0>(max, [], [])?;
        }
        if self.progress.remaining != 0
            && let Some(probe) = permit::next_probe(self.conn)
            && permit::can_send(self.conn, self.now)
            && let Some(max) = self.limit(max_len)
        {
            self.publish::<false, 0, false, false, false, false, 1, 0>(max, [probe], [])?;
        }
        Ok(false)
    }
}
