use o3::buffer::{raw::Initializer as _, write};
use std::time;
use write::SpareExt as _;

use crate::conn;
use crate::conn::life::datagram::Datagrams;
use crate::conn::output::recovery;
use crate::conn::output::transmit::{self, builder, effects, packet as emission, permit, stage};
use crate::conn::stream::state::receive;
use crate::conn::wire::{packet, path, permits};
use crate::proto::recovery::{numbers, pmtud};
use crate::security::crypto;
use crate::stream;
use crate::wire::{
    packet::{self as wire_packet, header, kind, long, short},
    stream::Initiator,
};
use emission::{plan::Body, seals};
use permits::Reservation as _;

use app::{datagram::direct, early, rtt, terminal};
use builder::app;
use permit::fit;
use receive::control;
use recovery::epochs;

pub(super) struct Batch<
    'a,
    'd,
    const DOMAIN: u8,
    B: stream::Recv,
    const TARGETS: usize,
    const EFFECTS: usize,
> {
    connection: &'a mut conn::Machine<'d, DOMAIN, B>,
    destination: transmit::Policy,
    records: builder::Records,
    destinations: [&'a mut Option<transmit::Destination>; TARGETS],
    effects: [&'a mut transmit::Effects; EFFECTS],
}

impl<'a, 'd, const DOMAIN: u8, B: stream::Recv, const TARGETS: usize, const EFFECTS: usize>
    Batch<'a, 'd, DOMAIN, B, TARGETS, EFFECTS>
{
    pub(super) fn new(
        conn: &'a mut conn::Machine<'d, DOMAIN, B>,
        policy: transmit::Policy,
        destinations: [&'a mut Option<transmit::Destination>; TARGETS],
        effects: [&'a mut transmit::Effects; EFFECTS],
    ) -> Self {
        Self {
            connection: conn,
            destination: policy,
            records: builder::Records::new(),
            destinations,
            effects,
        }
    }

    pub(super) fn fill<S: packet::Sink>(
        mut self,
        sink: &mut S,
        now: time::Instant,
        packets: usize,
        max_len: usize,
    ) -> Result<(), transmit::Error> {
        let pto = match stage::Stage::new(self.connection)
            .try_one_rtt(now)
            .map_err(|error| match error {
                transmit::Admission::Timing(error) => transmit::Error::Timing(error),
                error => transmit::Error::Admission(error.into_error()),
            })? {
            stage::Outcome::Ready(pto) => pto,
            stage::Outcome::Closed => return Ok(()),
        };
        if self
            .connection
            .try_terminal(now)
            .map_err(transmit::Error::Timing)?
        {
            if packets != 0 && self.connection.egress.lifecycle.close().is_some() {
                let mtu = max_len.min(self.connection.egress.cc.metrics().current_mtu() as usize);
                if let Some(ceiling) = permit::Permit::new(self.connection).send_limit(mtu) {
                    self.emit_close(sink, now, ceiling, &mut [])?;
                }
            }
            return Ok(());
        }
        let packets = self
            .connection
            .handshake
            .keys
            .write()
            .map_or(packets, |key| key.limit(packets));
        self.connection
            .egress
            .derived
            .reconcile(&mut self.connection.path, &mut self.connection.control)
            .map_err(transmit::Admission::from)?;
        let work = packets
            .min(conn::MAX_BATCH_PACKETS)
            .saturating_mul(conn::PACKET_CONTROL_CAPACITY);
        self.connection
            .control
            .reconcile_probes(work)
            .map_err(transmit::Admission::from)?;
        let can_control = permit::Permit::new(self.connection).can_stream_control();
        let work = if can_control { work } else { 0 };
        control::Drain::new(
            &mut self.connection.streams.state,
            &mut self.connection.control,
            work,
        )
        .drain()
        .map_err(transmit::Admission::from)?;
        let last = self.connection.egress.activity.last_activity;
        let mut sent = [false];
        let mtu = max_len.min(self.connection.egress.cc.metrics().current_mtu() as usize);
        let mut left = packets;
        let mut hs_done = false;

        let result: Result<bool, transmit::Admission> = (|| {
            stage::Stage::new(self.connection).snapshot(work, can_control)?;

            if left != 0 && self.connection.egress.recovery.probe.allowance.is_armed() {
                let keys = &self.connection.handshake.keys;
                let count = match self.connection.egress.recovery.probe.epoch {
                    Some(conn::Epoch::Initial) => {
                        keys.long.initial().map_or(left, |key| key.limit(left))
                    }
                    Some(conn::Epoch::Handshake) => {
                        keys.long.handshake().map_or(left, |key| key.limit(left))
                    }
                    Some(conn::Epoch::Application) if !keys.has_write() => {
                        keys.long.early().map_or(left, |key| key.limit(left))
                    }
                    _ => left,
                };
                let floor = left - count;
                while left != floor
                    && self.connection.egress.recovery.probe.allowance.is_armed()
                    && self
                        .connection
                        .egress
                        .recovery
                        .probe
                        .epoch
                        .is_some_and(|epoch| {
                            fit::can_probe(&permit::Permit::new(self.connection), epoch)
                        })
                {
                    let Some(ceiling) = permit::Permit::new(self.connection).send_limit(mtu) else {
                        break;
                    };
                    let Some(_) = self.emit_probe(sink, now, ceiling, &mut sent)? else {
                        break;
                    };
                    left -= 1;
                }
                if left != 0 && left == floor {
                    return Ok(true);
                }
            }

            if let Some(key) = self.connection.handshake.keys.long.initial() {
                let floor = left - key.limit(left);
                while left != floor {
                    let Some(intent) =
                        permit::Permit::new(self.connection).plan_crypto::<kind::Initial>(now)
                    else {
                        break;
                    };
                    let Some(ceiling) = permit::Permit::new(self.connection).send_limit(mtu) else {
                        break;
                    };
                    let Some(_) = (match intent {
                        permit::CryptoIntent::AckOnly => self
                            .emit_long::<kind::Initial, false, true, _, _>(
                                sink, now, ceiling, &mut sent,
                            ),
                        permit::CryptoIntent::CongestionControlledPacket => self
                            .emit_long::<kind::Initial, false, false, _, _>(
                                sink, now, ceiling, &mut sent,
                            ),
                    })?
                    else {
                        break;
                    };
                    left -= 1;
                    self.connection.egress.lifecycle.sent_initial = true;
                }
                if left != 0 && left == floor {
                    return Ok(true);
                }
            }

            if left != 0
                && !self.connection.handshake.keys.has_write()
                && let Some(key) = self.connection.handshake.keys.long.early()
            {
                let floor = left - key.limit(left);
                while left != floor && permit::Permit::new(self.connection).can_send(now) {
                    let Some(ceiling) = permit::Permit::new(self.connection).send_limit(mtu) else {
                        break;
                    };
                    let Some(_) = self.emit_long::<kind::ZeroRtt, false, false, _, _>(
                        sink, now, ceiling, &mut sent,
                    )?
                    else {
                        break;
                    };
                    left -= 1;
                }
                if left != 0 && left == floor {
                    return Ok(true);
                }
            }

            if let Some(key) = self.connection.handshake.keys.long.handshake() {
                let floor = left - key.limit(left);
                while left != floor {
                    let Some(intent) =
                        permit::Permit::new(self.connection).plan_crypto::<kind::Handshake>(now)
                    else {
                        break;
                    };
                    let Some(ceiling) = permit::Permit::new(self.connection).send_limit(mtu) else {
                        break;
                    };
                    let Some(_) = (match intent {
                        permit::CryptoIntent::AckOnly => self
                            .emit_long::<kind::Handshake, false, true, _, _>(
                                sink, now, ceiling, &mut sent,
                            ),
                        permit::CryptoIntent::CongestionControlledPacket => self
                            .emit_long::<kind::Handshake, false, false, _, _>(
                                sink, now, ceiling, &mut sent,
                            ),
                    })?
                    else {
                        break;
                    };
                    left -= 1;
                }
                if left != 0 && left == floor {
                    return Ok(true);
                }
            }

            if self.connection.handshake.keys.has_write() {
                for _ in 0..4096u32 {
                    if left == 0 {
                        break;
                    }
                    let Some(intent) = permit::Permit::new(self.connection).plan_one_rtt(now)
                    else {
                        break;
                    };
                    if intent == permit::AppIntent::CongestionControlledDatagram {
                        break;
                    }
                    let Some(ceiling) = permit::Permit::new(self.connection).send_limit(mtu) else {
                        break;
                    };
                    let (done, flight) = match intent {
                        permit::AppIntent::AckOnly => {
                            let Some(()) = self.emit_ack(sink, now, mtu, &mut sent)? else {
                                break;
                            };
                            (false, false)
                        }
                        permit::AppIntent::CongestionControlledPacket => {
                            let Some(pn) = conn::Epoch::Application
                                .bind_mut(&mut self.connection.egress.recovery.spaces)
                                .next()
                            else {
                                break;
                            };
                            let permit = self.connection.path.output().permit(
                                &self.connection.control,
                                ceiling,
                                &pn,
                            );
                            let Some(outcome) = self.emit_rtt::<false, false, true, _, _>(
                                sink,
                                now,
                                permit.route(),
                                permit.ceiling(),
                                &mut sent,
                            )?
                            else {
                                break;
                            };
                            outcome
                        }
                        permit::AppIntent::CongestionControlledDatagram => {
                            break;
                        }
                    };
                    left -= 1;
                    if done {
                        hs_done = true;
                    }
                    if intent == permit::AppIntent::CongestionControlledPacket && !flight {
                        break;
                    }
                }
                let payload = Datagrams::<DOMAIN, B, false>::new(self.connection).max_payload();
                while left != 0 {
                    let Some(data) = self.connection.egress.datagrams.pending_datagrams.front()
                    else {
                        break;
                    };
                    // A path change may invalidate an already owned unreliable payload.
                    if payload.is_none_or(|max| data.len() > max) {
                        self.connection.egress.datagrams.pop_front();
                        left -= 1;
                        continue;
                    }
                    let permit = permit::Permit::new(self.connection);
                    if !permit.can_send(now) || !permit.can_track() {
                        break;
                    }
                    let Some(ceiling) = permit.send_limit(mtu) else {
                        break;
                    };
                    let Some(_) = self.emit_datagram(sink, now, ceiling, &mut sent)? else {
                        break;
                    };
                    left -= 1;
                }
                if left != 0
                    && self
                        .connection
                        .receive
                        .packet_numbers
                        .is_ack_ready::<kind::OneRtt>(now)
                    && self.emit_ack(sink, now, mtu, &mut sent)?.is_some()
                {
                    left -= 1;
                }
                if left != 0
                    && let Some(probe) = permit::Permit::new(self.connection).next_probe()
                    && permit::Permit::new(self.connection).can_send(now)
                    && let Some(ceiling) = permit::Permit::new(self.connection).send_limit(max_len)
                {
                    self.emit_pmtud(sink, now, ceiling, &mut sent, probe)?;
                }
            }
            Ok(false)
        })();

        if hs_done && matches!(self.connection.peer.local, Initiator::Server) {
            epochs::Epochs::new(self.connection).discard(conn::Epoch::Handshake);
        }

        let timing = if sent[0] {
            let changed = last != self.connection.egress.activity.last_activity;
            self.connection.try_timers(now, changed, pto)
        } else {
            Ok(())
        };
        match (result, timing) {
            (Ok(exhausted), Ok(())) => {
                if exhausted {
                    stage::Stage::new(self.connection).exhaust_long();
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

    fn reserve<'sink, S: packet::Sink>(
        &self,
        sink: &'sink mut S,
        route: path::OutputRoute,
        limit: usize,
    ) -> Result<Option<(S::Reservation<'sink>, transmit::Destination)>, transmit::Admission> {
        let path = self.connection.path.output();
        let Some(destination) = path
            .target(route)
            .and_then(|peer| self.destination.resolve(peer))
        else {
            return Ok(None);
        };
        let ceiling = if route.path().is_none() {
            path.max_payload().get()
        } else {
            u16::MAX
        };
        let limit = limit.min(usize::from(ceiling.min(destination.max_payload()))) as u16;
        Ok(sink
            .reserve(limit, destination)?
            .map(|permit| (permit, destination)))
    }

    fn emit_short<R: permits::Reservation, const TRACKED: usize, const INSPECT: bool>(
        &mut self,
        mut permit: R,
        destination: transmit::Destination,
        number: numbers::Packet,
        phase: bool,
        route: path::OutputRoute,
        now: time::Instant,
        sent: &mut [bool; TRACKED],
        write: impl for<'out, 'crypto, 'view> FnOnce(
            &mut builder::Builder<'view, 'd, DOMAIN, B>,
            &'crypto mut crate::conn::wire::crypto::tx::Tx,
            &mut Option<crate::conn::wire::crypto::tx::Selection<'crypto>>,
            &mut write::Spare<'out>,
            &numbers::Packet,
            &mut Body,
        ) -> Result<bool, transmit::Admission>,
    ) -> Result<Option<(bool, bool)>, transmit::Admission> {
        let conn = &mut *self.connection;
        let header = short::Ref::new(conn.path.output().cid(route), number.encoding(), phase);
        let prefix = destination.prefix();
        let start = prefix.len();
        let head = header.encoded_len();
        let layout = header.layout();
        let width = header::widths::Width::from_pn(layout.encoding());
        let minimum = start + head + header::Payload::new(1, width).get();
        let mut out = match permit.spare().try_tail::<{ conn::TAG_LEN }>(minimum) {
            Ok(out) => out,
            Err(out) => {
                drop(out);
                permit.rollback();
                return Ok(None);
            }
        };
        // SAFETY: this exact suffix admitted prefix, this header, minimum body and tag.
        unsafe {
            let (len, spare) = out.spare_parts();
            let target = spare.as_mut_ptr();
            target
                .cast::<u8>()
                .copy_from_nonoverlapping(prefix.as_ptr(), start);
            header.initialize(target.add(start));
            *len += (start + head) as u32;
        }
        self.records.clear();
        let mut body = Body::new(conn::Epoch::Application);
        body.path.route = route;
        let mut selected = None;
        let mut build = builder::Builder {
            egress: &mut conn.egress,
            control: &mut conn.control,
            path: &mut conn.path,
            state: &mut conn.streams.state,
            receive: &mut conn.receive,
            peer: &mut conn.peer,
            records: &mut self.records,
        };
        let mut frames = out.spare();
        match write(
            &mut build,
            &mut conn.handshake.crypto,
            &mut selected,
            &mut frames,
            &number,
            &mut body,
        ) {
            Ok(true) => frames.commit(),
            Ok(false) => {
                drop(frames);
                drop(out);
                permit.rollback();
                return Ok(None);
            }
            Err(error) => {
                drop(frames);
                drop(out);
                permit.rollback();
                return Err(error);
            }
        }
        let (records, crypto) = match build.records.reserve(
            &mut build.egress.recovery.packet_journals,
            build.state,
            build.control,
            &mut build.path.local,
            &number,
            &body,
            selected,
        ) {
            Ok(reserved) => reserved,
            Err(error) => {
                drop(out);
                permit.rollback();
                return Err(error.into_error());
            }
        };
        let padding = header::Payload::padding(out.len() - start - head, width);
        let end = out.len() + padding;
        let bytes = std::num::NonZero::<usize>::MIN.saturating_add(end - start + conn::TAG_LEN - 1);
        let amp = match emission::admit(&build.egress.activity, destination, bytes) {
            Ok(amp) => amp,
            Err(error) => {
                drop(out);
                permit.rollback();
                return Err(error);
            }
        };
        let number = match conn::Epoch::Application
            .bind_mut(&mut build.egress.recovery.spaces)
            .bind(number)
        {
            Ok(number) => number,
            Err(_) => {
                drop(out);
                permit.rollback();
                return Ok(None);
            }
        };
        let Some(key) = conn.handshake.keys.write() else {
            drop(number.release());
            drop(out);
            permit.rollback();
            return Ok(None);
        };
        let key = match key.permit() {
            Ok(key) => key,
            Err(error) => {
                drop(out);
                permit.rollback();
                return Err(transmit::Admission::Protection(error));
            }
        };
        let number = number.begin();
        if padding != 0 {
            // SAFETY: the original minimum admission retained this padding before the tag.
            unsafe {
                let (len, spare) = out.spare_parts();
                spare
                    .as_mut_ptr()
                    .cast::<u8>()
                    .write_bytes(crate::wire::frame::TYPE_PADDING, padding);
                *len += padding as u32;
            }
        }
        // SAFETY: layout and initialized bytes come from the same header and root loan.
        let tag = match unsafe {
            crypto::output::raw::seal(key.key(), out.as_mut_slice(), &layout, start, end)
        } {
            Ok(tag) => tag,
            Err(error) => {
                drop(out);
                permit.rollback();
                return Err(transmit::Admission::Protection(error));
            }
        };
        let mut out = out.tail(&tag);
        // SAFETY: that exact native seal succeeded and its tag now initializes the sample.
        let number = match unsafe {
            crypto::output::raw::mask(key.key(), out.as_mut_slice(), &layout, start, number)
        } {
            Ok(number) => number,
            Err(error) => {
                drop(out);
                permit.rollback();
                return Err(transmit::Admission::Protection(error));
            }
        };
        out.commit();
        key.finish(&number);
        body.bytes = bytes.get();
        let Some(ready) = permit.validate(destination.overhead()) else {
            return Ok(None);
        };
        let flight = body.flags.is_in_flight();
        let (observed, done) = emission::record::<EFFECTS, INSPECT, B>(records, crypto, &body, now);
        effects::commit(
            build.egress,
            &mut conn.handshake.keys,
            &mut build.receive.packet_numbers,
            build.path,
            build.control,
            &mut build.peer.reconcile,
            &mut body,
            number,
            amp,
            now,
        );
        publish::<R, TARGETS, EFFECTS, TRACKED>(
            ready,
            destination,
            observed,
            &mut self.destinations,
            &mut self.effects,
            sent,
        );
        Ok(Some((done, flight)))
    }

    fn emit_rtt<
        const PTO: bool,
        const ACK: bool,
        const INSPECT: bool,
        S: packet::Sink,
        const TRACKED: usize,
    >(
        &mut self,
        sink: &mut S,
        now: time::Instant,
        route: path::OutputRoute,
        max: usize,
        sent: &mut [bool; TRACKED],
    ) -> Result<Option<(bool, bool)>, transmit::Admission> {
        let Some((permit, destination)) = self.reserve(sink, route, max)? else {
            return Ok(None);
        };
        let Some(key) = self.connection.handshake.keys.write() else {
            permit.rollback();
            return Ok(None);
        };
        let phase = key.is_key_phase();
        let Some(number) = conn::Epoch::Application
            .bind(&self.connection.egress.recovery.spaces)
            .next()
        else {
            permit.rollback();
            return Ok(None);
        };
        self.emit_short::<_, TRACKED, INSPECT>(
            permit,
            destination,
            number,
            phase,
            route,
            now,
            sent,
            |build, tx, selected, frames, number, body| {
                let limit = frames.remaining();
                // SAFETY: this root loan retains the admitted body suffix and limit.
                unsafe {
                    rtt::write::<PTO, ACK, DOMAIN, B>(
                        build,
                        tx,
                        selected,
                        now,
                        frames,
                        limit,
                        number,
                        body,
                        !PTO && S::PAD_TO_CEILING,
                    )
                }
            },
        )
    }

    fn emit_ack<S: packet::Sink, const TRACKED: usize>(
        &mut self,
        sink: &mut S,
        now: time::Instant,
        bytes: usize,
        sent: &mut [bool; TRACKED],
    ) -> Result<Option<()>, transmit::Admission> {
        let Some(limit) = permit::Permit::new(self.connection).send_limit(bytes) else {
            return Ok(None);
        };
        self.emit_rtt::<false, true, false, S, TRACKED>(
            sink,
            now,
            path::OutputRoute::ACTIVE,
            limit,
            sent,
        )
        .map(|sent| sent.map(|_| ()))
    }

    fn emit_datagram<S: packet::Sink, const TRACKED: usize>(
        &mut self,
        sink: &mut S,
        now: time::Instant,
        max: usize,
        sent: &mut [bool; TRACKED],
    ) -> Result<Option<(bool, bool)>, transmit::Admission> {
        let route = path::OutputRoute::ACTIVE;
        let Some((permit, destination)) = self.reserve(sink, route, max)? else {
            return Ok(None);
        };
        let Some(key) = self.connection.handshake.keys.write() else {
            permit.rollback();
            return Ok(None);
        };
        let phase = key.is_key_phase();
        let Some(number) = conn::Epoch::Application
            .bind(&self.connection.egress.recovery.spaces)
            .next()
        else {
            permit.rollback();
            return Ok(None);
        };
        self.emit_short::<_, TRACKED, false>(
            permit,
            destination,
            number,
            phase,
            route,
            now,
            sent,
            |build, _, _, frames, number, body| {
                let limit = frames.remaining();
                // SAFETY: the same root loan retains this admitted body limit.
                unsafe { direct::write(build, now, frames, limit, number, body) }
            },
        )
    }

    fn emit_pmtud<S: packet::Sink, const TRACKED: usize>(
        &mut self,
        sink: &mut S,
        now: time::Instant,
        max: usize,
        sent: &mut [bool; TRACKED],
        probe: pmtud::Probe,
    ) -> Result<Option<(bool, bool)>, transmit::Admission> {
        let route = path::OutputRoute::ACTIVE;
        let Some((permit, destination)) = self.reserve(sink, route, max)? else {
            return Ok(None);
        };
        let Some(key) = self.connection.handshake.keys.write() else {
            permit.rollback();
            return Ok(None);
        };
        let phase = key.is_key_phase();
        if !permit::can_track(
            &self.connection.egress,
            &self.connection.streams.state.transmit.deliveries,
        ) || probe.get() > permit.capacity() - destination.overhead()
        {
            permit.rollback();
            return Ok(None);
        }
        let Some(number) = conn::Epoch::Application
            .bind(&self.connection.egress.recovery.spaces)
            .next()
        else {
            permit.rollback();
            return Ok(None);
        };
        let overhead = 1 + self.connection.path.peer.id().len() + usize::from(number.encoded_len());
        let Some(space) = probe
            .get()
            .checked_sub(overhead + conn::TAG_LEN)
            .and_then(|space| space.checked_sub(1))
        else {
            permit.rollback();
            return Ok(None);
        };
        self.emit_short::<_, TRACKED, false>(
            permit,
            destination,
            number,
            phase,
            route,
            now,
            sent,
            |build, _, _, frames, _, body| {
                // SAFETY: the same pre-header fit retained space plus one PING byte.
                unsafe { terminal::write_probe(build, now, frames, space, probe, body) }?;
                Ok(true)
            },
        )
    }

    fn emit_close<S: packet::Sink, const TRACKED: usize>(
        &mut self,
        sink: &mut S,
        now: time::Instant,
        max: usize,
        sent: &mut [bool; TRACKED],
    ) -> Result<Option<()>, transmit::Admission> {
        let Some((permit, destination)) = self.reserve(sink, path::OutputRoute::ACTIVE, max)?
        else {
            return Ok(None);
        };
        if let Some(key) = self.connection.handshake.keys.write() {
            let phase = key.is_key_phase();
            terminal::emit_short::<DOMAIN, B, _, TARGETS, EFFECTS, TRACKED>(
                self.connection,
                destination,
                permit,
                now,
                &mut self.destinations,
                &mut self.effects,
                sent,
                phase,
            )
        } else if self.connection.handshake.keys.long.handshake().is_some() {
            terminal::emit_long::<DOMAIN, B, _, TARGETS, EFFECTS, TRACKED, kind::Handshake>(
                self.connection,
                destination,
                permit,
                now,
                &mut self.destinations,
                &mut self.effects,
                sent,
            )
        } else if self.connection.handshake.keys.long.initial().is_some() {
            terminal::emit_long::<DOMAIN, B, _, TARGETS, EFFECTS, TRACKED, kind::Initial>(
                self.connection,
                destination,
                permit,
                now,
                &mut self.destinations,
                &mut self.effects,
                sent,
            )
        } else {
            permit.rollback();
            Ok(None)
        }
    }

    fn emit_long<K, const PTO: bool, const ACK: bool, S: packet::Sink, const TRACKED: usize>(
        &mut self,
        sink: &mut S,
        now: time::Instant,
        max: usize,
        sent: &mut [bool; TRACKED],
    ) -> Result<Option<()>, transmit::Admission>
    where
        K: seals::LongKind,
    {
        let Some((mut permit, destination)) = self.reserve(sink, path::OutputRoute::ACTIVE, max)?
        else {
            return Ok(None);
        };
        let out = permit.spare();
        let Some((number, limit, elicits)) = fit::crypto::<K, PTO, DOMAIN, B>(
            &permit::Permit::new(self.connection),
            out.remaining() - destination.overhead(),
        ) else {
            drop(out);
            permit.rollback();
            return Ok(None);
        };
        if PTO && (!elicits || ACK) {
            drop(out);
            permit.rollback();
            return Ok(None);
        }
        let limit = limit.get();
        self.records.clear();
        let conn = &mut *self.connection;
        let (tx, keys) = (&mut conn.handshake.crypto, &mut conn.handshake.keys);
        let mut selected = None;
        let mut body = Body::new(K::SPACE);
        conn.scratch.frames.clear();
        let mut build = builder::Builder {
            egress: &mut conn.egress,
            control: &mut conn.control,
            path: &mut conn.path,
            state: &mut conn.streams.state,
            receive: &mut conn.receive,
            peer: &mut conn.peer,
            records: &mut self.records,
        };
        let frames = if K::TYPE == wire_packet::LONG_ZERO_RTT {
            early::write::<PTO, DOMAIN, B>(
                &mut build,
                &mut write::Append::new(&mut conn.scratch.frames),
                limit,
                &mut body,
            )
        } else if K::TYPE == wire_packet::LONG_INITIAL {
            builder::crypto::write::<kind::Initial, PTO, ACK, DOMAIN, B>(
                &mut build,
                tx,
                &mut selected,
                now,
                &mut write::Append::new(&mut conn.scratch.frames),
                limit,
                elicits,
                &number,
                &mut body,
            )
        } else {
            builder::crypto::write::<kind::Handshake, PTO, ACK, DOMAIN, B>(
                &mut build,
                tx,
                &mut selected,
                now,
                &mut write::Append::new(&mut conn.scratch.frames),
                limit,
                elicits,
                &number,
                &mut body,
            )
        };
        match frames {
            Ok(true) => {}
            Ok(false) => {
                drop(out);
                permit.rollback();
                return Ok(None);
            }
            Err(error) => {
                drop(out);
                permit.rollback();
                return Err(error);
            }
        }
        let scid = conn.path.local.id();
        let fields = long::Fields {
            version: wire_packet::QUIC_V1,
            dcid: conn.path.peer.id().as_ref_id(),
            scid: scid.as_ref_id(),
            token: (K::TYPE == wire_packet::LONG_INITIAL).then(|| conn.path.origin.initial()),
            packet_number: number.encoding(),
        };
        conn.scratch.header.clear();
        let failed = {
            let mut out = out;
            'build: {
                let encoded;
                let reserved;
                if K::TYPE == wire_packet::LONG_ZERO_RTT {
                    encoded = match header::Body::<K>::try_new(
                        fields,
                        &mut conn.scratch.header,
                        &conn.scratch.frames,
                    ) {
                        Ok(encoded) => encoded,
                        Err(error) => {
                            break 'build Err(transmit::Admission::Header {
                                epoch: K::SPACE,
                                error,
                            });
                        }
                    };
                    reserved = match self.records.reserve(
                        &mut conn.egress.recovery.packet_journals,
                        &mut conn.streams.state,
                        &mut conn.control,
                        &mut conn.path.local,
                        &number,
                        &body,
                        selected,
                    ) {
                        Ok(reserved) => reserved,
                        Err(error) => break 'build Err(error.into_error()),
                    };
                } else {
                    reserved = match self.records.reserve(
                        &mut conn.egress.recovery.packet_journals,
                        &mut conn.streams.state,
                        &mut conn.control,
                        &mut conn.path.local,
                        &number,
                        &body,
                        selected,
                    ) {
                        Ok(reserved) => reserved,
                        Err(error) => break 'build Err(error.into_error()),
                    };
                    encoded = match header::Body::<K>::try_new(
                        fields,
                        &mut conn.scratch.header,
                        &conn.scratch.frames,
                    ) {
                        Ok(encoded) => encoded,
                        Err(error) => {
                            break 'build Err(transmit::Admission::Header {
                                epoch: K::SPACE,
                                error,
                            });
                        }
                    };
                }
                let (records, crypto) = reserved;
                let bytes = encoded.wire_len();
                let amp = match emission::admit(&conn.egress.activity, destination, bytes) {
                    Ok(amp) => amp,
                    Err(error) => break 'build Err(error),
                };
                let number = match K::SPACE
                    .bind_mut(&mut conn.egress.recovery.spaces)
                    .bind(number)
                {
                    Ok(number) => number,
                    Err(_) => break 'build Ok(None),
                };
                let Some(key) = K::write_key(keys) else {
                    drop(number.release());
                    break 'build Ok(None);
                };
                let key = match key.permit() {
                    Ok(key) => key,
                    Err(error) => break 'build Err(transmit::Admission::Protection(error)),
                };
                let number = number.begin();
                // SAFETY: this original fit retains the immutable encoded source and exact suffix.
                let number = match unsafe {
                    header::body::raw::seal(key, &mut out, &encoded, destination.prefix(), number)
                } {
                    Ok(number) => number,
                    Err(error) => break 'build Err(transmit::Admission::Protection(error)),
                };
                out.commit();
                body.bytes = bytes.get();
                conn.scratch.header.clear();
                conn.scratch.frames.clear();
                let Some(ready) = permit.validate(destination.overhead()) else {
                    return Ok(None);
                };
                let (observed, _) =
                    emission::record::<EFFECTS, false, B>(records, crypto, &body, now);
                effects::commit(
                    &mut conn.egress,
                    keys,
                    &mut conn.receive.packet_numbers,
                    &mut conn.path,
                    &conn.control,
                    &mut conn.peer.reconcile,
                    &mut body,
                    number,
                    amp,
                    now,
                );
                if K::SPACE == conn::Epoch::Handshake
                    && !self.connection.is_closing()
                    && matches!(self.connection.peer.local, Initiator::Client)
                    && self.connection.handshake.keys.long.initial().is_some()
                {
                    epochs::Epochs::new(self.connection).discard(conn::Epoch::Initial);
                    self.connection
                        .peer
                        .reconcile
                        .insert(conn::Effects::RECOVERY);
                }
                publish::<S::Reservation<'_>, TARGETS, EFFECTS, TRACKED>(
                    ready,
                    destination,
                    observed,
                    &mut self.destinations,
                    &mut self.effects,
                    sent,
                );
                return Ok(Some(()));
            }
        };
        conn.scratch.header.clear();
        conn.scratch.frames.clear();
        permit.rollback();
        failed
    }

    fn emit_probe<S: packet::Sink, const TRACKED: usize>(
        &mut self,
        sink: &mut S,
        now: time::Instant,
        max: usize,
        sent: &mut [bool; TRACKED],
    ) -> Result<Option<()>, transmit::Admission> {
        match self.connection.egress.recovery.probe.epoch {
            Some(conn::Epoch::Initial) => {
                self.emit_long::<kind::Initial, true, false, S, TRACKED>(sink, now, max, sent)
            }
            Some(conn::Epoch::Handshake) => {
                self.emit_long::<kind::Handshake, true, false, S, TRACKED>(sink, now, max, sent)
            }
            Some(conn::Epoch::Application) if self.connection.handshake.keys.has_write() => self
                .emit_rtt::<true, false, false, S, TRACKED>(
                    sink,
                    now,
                    path::OutputRoute::ACTIVE,
                    max,
                    sent,
                )
                .map(|sent| sent.map(|_| ())),
            Some(conn::Epoch::Application) => {
                self.emit_long::<kind::ZeroRtt, true, false, S, TRACKED>(sink, now, max, sent)
            }
            None => Ok(None),
        }
    }
}

pub(super) fn publish<
    R: permits::Reservation,
    const TARGETS: usize,
    const EFFECTS: usize,
    const TRACKED: usize,
>(
    ready: R::Validated,
    destination: transmit::Destination,
    observed: transmit::Effects,
    destinations: &mut [&mut Option<transmit::Destination>; TARGETS],
    effects: &mut [&mut transmit::Effects; EFFECTS],
    sent: &mut [bool; TRACKED],
) {
    if let Some(target) = destinations.first_mut() {
        **target = Some(destination);
    }
    if let Some(effects) = effects.first_mut() {
        effects.insert(observed);
    }
    if let Some(sent) = sent.first_mut() {
        *sent = true;
    }
    R::publish(ready);
}
