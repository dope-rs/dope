use crate::conn::output::{Activity, AmpError, AmpSent};
pub(in crate::conn::output::transmit) mod seals;
use crate::conn;
use crate::conn::output::transmit::builder::{ack, app::terminal};
use crate::conn::output::transmit::{
    self, Admission, builder, effects,
    permit::{self, fit},
    stage,
};
use crate::conn::output::{
    Count,
    control::{self, encode},
    journals::{self, Transmission, table},
};
use crate::conn::stream::state::transmit::log::{self, RetryWork, journal};
use crate::conn::wire::{
    crypto::tx::Prepared,
    packet::{Destination, Sink},
    path::OutputRoute,
};
use crate::errors::SendFailure;
use crate::proto::{
    datagram,
    path::Peer,
    recovery::{numbers, pmtud},
};
use crate::security::crypto::output;
use crate::stream;
use crate::wire::{
    frame,
    packet::{
        self,
        header::{self, Payload, widths::Width},
        kind, long, short,
    },
    stream::Initiator,
};
use encode::Transaction as _;
use o3::buffer::write::Commit;
use o3::buffer::write::Sink as _;
use o3::buffer::{self, write};
use o3::depot::{array, capacity::Reason};
use std::{net::SocketAddr, num::NonZero, ptr, slice, time};

pub(in crate::conn::output) fn emit<
    const LONG: bool,
    const TYPE: u8,
    const CLOSE: bool,
    const PTO: bool,
    const ACK: bool,
    const DATAGRAM: bool,
    const INSPECT: bool,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    const C: usize,
    const S: usize,
    const P: usize,
    const N: usize,
    const RANGE: usize,
    const TARGETS: usize,
    O: Sink<RANGE>,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    sink: &mut O,
    controls: &mut array::Vec<encode::Written, C>,
    streams: &mut array::Vec<journal::Entry, S>,
    active: &O::Destination,
    maximum: usize,
    now: time::Instant,
    probes: [pmtud::Probe; P],
    chosen: [numbers::Packet; N],
    targets: &mut [Option<SocketAddr>; TARGETS],
) -> Result<Option<(bool, bool)>, Admission> {
    let (route, cid, maximum, selected) = match chosen.first() {
        Some(number) => conn.path.output_route(&conn.control, maximum, number),
        None => (
            OutputRoute::ACTIVE,
            conn.path.peer.id(),
            maximum.min(usize::from(conn.path.address.max_payload().get())),
            None,
        ),
    };
    let target = O::Destination::select(active, selected);
    let limit = maximum.min(usize::from(target.max_payload().get())) as u16;
    let outer = u32::from(limit) + target.overhead() as u32;
    let Some(mut reserved) = sink.reserve(outer, target.overhead())? else {
        return Ok(None);
    };
    let target = &target;
    let result: Result<Option<(bool, bool, [usize; RANGE])>, Admission> = 'packet: {
        let phase = if CLOSE {
            if let Some(key) = conn.handshake.keys.write() {
                key.is_key_phase()
            } else if conn.handshake.keys.long.handshake().is_some() {
                // SAFETY: the same reservation admitted this unchanged outer extent.
                let out = unsafe { O::out(&mut reserved, outer) };
                break 'packet unsafe {
                    long::<kind::Handshake, CLOSE, PTO, ACK, DOMAIN, B, TRACKED, _, C, S, RANGE>(
                        conn, controls, streams, out, target, now,
                    )
                };
            } else if conn.handshake.keys.long.initial().is_some() {
                // SAFETY: the same reservation admitted this unchanged outer extent.
                let out = unsafe { O::out(&mut reserved, outer) };
                break 'packet unsafe {
                    long::<kind::Initial, CLOSE, PTO, ACK, DOMAIN, B, TRACKED, _, C, S, RANGE>(
                        conn, controls, streams, out, target, now,
                    )
                };
            } else {
                break 'packet Ok(None);
            }
        } else if LONG {
            if TYPE == packet::LONG_INITIAL {
                if conn.handshake.keys.long.initial().is_none() {
                    break 'packet Ok(None);
                }
                // SAFETY: the same reservation admitted this unchanged outer extent.
                let out = unsafe { O::out(&mut reserved, outer) };
                break 'packet unsafe {
                    long::<kind::Initial, CLOSE, PTO, ACK, DOMAIN, B, TRACKED, _, C, S, RANGE>(
                        conn, controls, streams, out, target, now,
                    )
                };
            } else if TYPE == packet::LONG_ZERO_RTT {
                if <kind::ZeroRtt as seals::LongKind>::write_key(&conn.handshake.keys).is_none() {
                    break 'packet Ok(None);
                }
                // SAFETY: the same reservation admitted this unchanged outer extent.
                let out = unsafe { O::out(&mut reserved, outer) };
                break 'packet unsafe {
                    long::<kind::ZeroRtt, CLOSE, PTO, ACK, DOMAIN, B, TRACKED, _, C, S, RANGE>(
                        conn, controls, streams, out, target, now,
                    )
                };
            } else {
                if conn.handshake.keys.long.handshake().is_none() {
                    break 'packet Ok(None);
                }
                // SAFETY: the same reservation admitted this unchanged outer extent.
                let out = unsafe { O::out(&mut reserved, outer) };
                break 'packet unsafe {
                    long::<kind::Handshake, CLOSE, PTO, ACK, DOMAIN, B, TRACKED, _, C, S, RANGE>(
                        conn, controls, streams, out, target, now,
                    )
                };
            }
        } else if let Some(key) = conn.handshake.keys.write() {
            key.is_key_phase()
        } else {
            break 'packet Ok(None);
        };
        // SAFETY: key selection succeeded after the original native reservation.
        let out = unsafe { O::out(&mut reserved, outer) };
        let close = if CLOSE {
            let Some(close) = conn.egress.lifecycle.close() else {
                break 'packet Ok(None);
            };
            Some(close)
        } else {
            None
        };
        let probe = probes.first().copied();
        if let Some(probe) = probe
            && (!permit::can_track(&conn.egress)
                || probe.get() > out.remaining() - target.overhead())
        {
            break 'packet Ok(None);
        }
        let number = match chosen.into_iter().next() {
            Some(number) => number,
            None => {
                let Some(number) = conn::Epoch::Application
                    .bind(&conn.egress.recovery.spaces)
                    .next()
                else {
                    break 'packet Ok(None);
                };
                number
            }
        };
        let header = short::Ref::new(cid.as_ref_id(), number.encoding(), phase);
        let prefix = target.prefix();
        let start = prefix.len();
        let head = header.encoded_len();
        let closing = if let Some(close) = close {
            let Some(limit) = (out.remaining() - start)
                .checked_sub(head + conn::TAG_LEN)
                .and_then(NonZero::new)
            else {
                break 'packet Ok(None);
            };
            let Some((code, fixed)) = terminal::admit(close, conn::Epoch::Application, limit)
            else {
                break 'packet Ok(None);
            };
            Some((close, limit, code, fixed))
        } else {
            None
        };
        let space = if let Some(probe) = probe {
            let Some(space) = probe.get().checked_sub(head + conn::TAG_LEN + 1) else {
                break 'packet Ok(None);
            };
            space
        } else {
            0
        };
        let layout = header.layout();
        let width = Width::from_pn(layout.encoding());
        let minimum = start + head + Payload::new(1, width).get();
        let Ok(mut out) = out.try_tail::<{ conn::TAG_LEN }>(minimum) else {
            break 'packet Ok(None);
        };
        // SAFETY: the same empty suffix admits this prefix, header, minimum body and tag.
        unsafe {
            let (len, spare) = out.spare_parts();
            let target = spare.as_mut_ptr();
            target
                .cast::<u8>()
                .copy_from_nonoverlapping(prefix.as_ptr(), start);
            buffer::raw::Initializer::initialize(
                header,
                slice::from_raw_parts_mut(target.add(start), head),
            );
            *len += (start + head) as u32;
        }
        let body = out.len();
        let limit = body + out.remaining();
        *controls = array::Vec::new();
        *streams = array::Vec::new();
        let mut ack = numbers::AckCommit::NONE;
        let mut elicit = false;
        let mut selected = None;
        if let Some((close, room, code, fixed)) = closing {
            // SAFETY: the original reason truncation stays in this exact body limit.
            (match unsafe {
                terminal::write_close(
                    close,
                    conn.peer.local,
                    &mut out,
                    room,
                    fixed,
                    code,
                    conn::Epoch::Application,
                )
            } {
                Ok(value) => value,
                Err(error) => break 'packet Err(error.into()),
            });
        } else if let Some(_) = probe {
            let end = body + space;
            // SAFETY: the original PMTU fit leaves one PING byte after this ACK extent.
            ack = match unsafe {
                ack::append::<kind::OneRtt, false, _>(
                    &conn.receive.packet_numbers,
                    now,
                    &mut out,
                    end,
                )
            } {
                Ok(value) => value,
                Err(never) => match never {},
            };
            let padding = end - out.len();
            unsafe {
                (match frame::raw::Writer::<false>::write(&mut out, [&[frame::TYPE_PING]]) {
                    Ok(value) => value,
                    Err(never) => match never {},
                });
                (match out.fill_exact(padding, frame::TYPE_PADDING) {
                    Ok(value) => value,
                    Err(never) => match never {},
                });
            }
            elicit = true;
        } else if DATAGRAM {
            let Some(data) = conn.egress.datagrams.pending_datagrams.front() else {
                break 'packet Ok(None);
            };
            let needed = Payload::new(data.len() + 1, width).get();
            ack = match unsafe {
                ack::append::<kind::OneRtt, false, _>(
                    &conn.receive.packet_numbers,
                    now,
                    &mut out,
                    limit.saturating_sub(needed),
                )
            } {
                Ok(value) => value,
                Err(never) => match never {},
            };
            elicit = needed <= limit.saturating_sub(out.len());
            if elicit {
                let plain = out.len() - body + data.len() + 1;
                let padding = Payload::padding(plain, width);
                // SAFETY: this DATAGRAM admitted includes its padding and complete payload.
                unsafe {
                    (match out.fill_exact(padding, frame::TYPE_PADDING) {
                        Ok(value) => value,
                        Err(never) => match never {},
                    });
                    (match frame::raw::Writer::<false>::write(
                        &mut out,
                        [&[frame::TYPE_DATAGRAM], data],
                    ) {
                        Ok(value) => value,
                        Err(never) => match never {},
                    });
                }
            }
            if out.len() == body {
                break 'packet Ok(None);
            }
        } else if ACK {
            if PTO {
                break 'packet Ok(None);
            }
            ack = match unsafe {
                ack::append::<kind::OneRtt, true, _>(
                    &conn.receive.packet_numbers,
                    now,
                    &mut out,
                    limit,
                )
            } {
                Ok(value) => value,
                Err(never) => match never {},
            };
            if out.len() == body {
                break 'packet Ok(None);
            }
        } else if PTO {
            ack = match unsafe {
                ack::append::<kind::OneRtt, false, _>(
                    &conn.receive.packet_numbers,
                    now,
                    &mut out,
                    limit.saturating_sub(1),
                )
            } {
                Ok(value) => value,
                Err(never) => match never {},
            };
            selected = match unsafe {
                conn.handshake.crypto.write::<true, _>(
                    conn::Epoch::Application,
                    limit.saturating_sub(out.len()),
                    &mut out,
                )
            } {
                Ok(value) => value,
                Err(never) => match never {},
            };
            elicit = selected.is_some();
            (match encode::probes(
                &conn.control,
                controls,
                &conn.path,
                &mut out,
                limit,
                &mut elicit,
            ) {
                Ok(value) => value,
                Err(error) => break 'packet Err(error.into()),
            });
            let mut work = conn.streams.state.transmit.deliveries.probe_work();
            while let Some(vacant) = streams.vacancy() {
                let next = match unsafe {
                    log::probe(
                        &mut conn.streams.state.transmit,
                        &mut work,
                        vacant.as_slice(),
                        &mut out,
                        limit,
                    )
                } {
                    Ok(value) => value,
                    Err(never) => match never {},
                };
                let Some(probe) = next else { break };
                vacant.insert(journal::Entry::Probe(probe));
                elicit = true;
            }
            if !elicit {
                if out.len() >= limit {
                    break 'packet Ok(None);
                }
                (match unsafe {
                    frame::raw::Writer::<false>::write(&mut out, [&[frame::TYPE_PING]])
                } {
                    Ok(value) => value,
                    Err(never) => match never {},
                });
            }
            elicit = true;
        } else {
            let track = permit::can_track(&conn.egress);
            let capacity = if track {
                conn.egress.recovery.packet_journals.pools.budget()
            } else {
                journals::Demand {
                    controls: Count::ZERO,
                    streams: Count::ZERO,
                }
            };
            if route.path().is_some() {
                if !(match encode::ready::<{ control::PATH_RESPONSE }, false, _, C>(
                    &conn.control,
                    controls,
                    capacity.controls,
                    &conn.path,
                    route,
                    &mut out,
                    limit,
                    &mut elicit,
                ) {
                    Ok(value) => value,
                    Err(error) => break 'packet Err(error.into()),
                }) {
                    (match encode::ready::<{ control::PATH_CHALLENGE }, false, _, C>(
                        &conn.control,
                        controls,
                        capacity.controls,
                        &conn.path,
                        route,
                        &mut out,
                        limit,
                        &mut elicit,
                    ) {
                        Ok(value) => value,
                        Err(error) => break 'packet Err(error.into()),
                    });
                }
            } else {
                ack = match unsafe {
                    ack::append::<kind::OneRtt, false, _>(
                        &conn.receive.packet_numbers,
                        now,
                        &mut out,
                        limit,
                    )
                } {
                    Ok(value) => value,
                    Err(never) => match never {},
                };
                let control = track && conn.control.storage.has_sendable();
                if control {
                    (match encode::ready::<{ control::PREFIX }, false, _, C>(
                        &conn.control,
                        controls,
                        capacity.controls,
                        &conn.path,
                        route,
                        &mut out,
                        limit,
                        &mut elicit,
                    ) {
                        Ok(value) => value,
                        Err(error) => break 'packet Err(error.into()),
                    });
                }
                if track {
                    selected = match unsafe {
                        conn.handshake.crypto.write::<false, _>(
                            conn::Epoch::Application,
                            limit.saturating_sub(out.len()),
                            &mut out,
                        )
                    } {
                        Ok(value) => value,
                        Err(never) => match never {},
                    };
                }
                elicit |= selected.is_some();
                if control
                    && !(match encode::ready::<{ control::PATH_RESPONSE }, true, _, C>(
                        &conn.control,
                        controls,
                        capacity.controls,
                        &conn.path,
                        route,
                        &mut out,
                        limit,
                        &mut elicit,
                    ) {
                        Ok(value) => value,
                        Err(error) => break 'packet Err(error.into()),
                    })
                    && !(match encode::ready::<{ control::PATH_CHALLENGE }, true, _, C>(
                        &conn.control,
                        controls,
                        capacity.controls,
                        &conn.path,
                        route,
                        &mut out,
                        limit,
                        &mut elicit,
                    ) {
                        Ok(value) => value,
                        Err(error) => break 'packet Err(error.into()),
                    })
                {
                    (match encode::ready::<{ control::SUFFIX }, false, _, C>(
                        &conn.control,
                        controls,
                        capacity.controls,
                        &conn.path,
                        route,
                        &mut out,
                        limit,
                        &mut elicit,
                    ) {
                        Ok(value) => value,
                        Err(error) => break 'packet Err(error.into()),
                    });
                }
                let mut left = conn::PACKET_STREAM_CAPACITY;
                let mut work = RetryWork::new(&mut left);
                while track
                    && streams.len() < usize::from(capacity.streams.get())
                    && let Some(vacant) = streams.vacancy()
                {
                    let next = match unsafe {
                        log::retry(
                            &mut conn.streams.state.transmit,
                            &mut work,
                            vacant.as_slice(),
                            &mut out,
                            limit,
                        )
                    } {
                        Ok(value) => value,
                        Err(never) => match never {},
                    };
                    let Some(retry) = next else { break };
                    vacant.insert(journal::Entry::Retry(retry));
                    elicit = true;
                }
                if track {
                    (match unsafe {
                        conn.streams.state.transmit.write::<false, _, C, S>(
                            &mut conn.control,
                            &conn.path,
                            false,
                            controls,
                            streams,
                            capacity,
                            &mut out,
                            limit,
                            &mut elicit,
                        )
                    } {
                        Ok(value) => value,
                        Err(error) => break 'packet Err(error.into()),
                    });
                }
            }
            if out.len() == body {
                break 'packet Ok(None);
            }
        }
        if O::PAD && !PTO && !DATAGRAM && !CLOSE && probe.is_none() && elicit && out.len() < limit {
            let needed = limit - out.len();
            (match unsafe { out.fill_exact(needed, frame::TYPE_PADDING) } {
                Ok(value) => value,
                Err(never) => match never {},
            });
        }
        if controls.as_slice().iter().any(|record| {
            matches!(
                record.kind(),
                frame::TYPE_PATH_CHALLENGE | frame::TYPE_PATH_RESPONSE
            )
        }) {
            let padded = builder::short_for(pmtud::BASE_PMTU as usize, head, width);
            if route.path().is_none()
                && limit - body < padded
                && permit::limit(
                    &conn.egress.activity,
                    conn.path.address.overhead(),
                    pmtud::BASE_PMTU as usize,
                )
                .is_some_and(|limit| limit >= pmtud::BASE_PMTU as usize)
            {
                break 'packet Ok(None);
            }
            let end = body + padded.min(limit - body);
            if out.len() < end {
                let needed = end - out.len();
                (match unsafe { out.fill_exact(needed, frame::TYPE_PADDING) } {
                    Ok(value) => value,
                    Err(never) => match never {},
                });
            }
        }
        let tracked = !CLOSE
            && (elicit
                || !controls.is_empty()
                || !streams.is_empty()
                || selected.is_some()
                || probe.is_some());
        let admitted = if tracked {
            let (pending, sent) =
                match journal::reserve(&mut conn.streams.state.transmit, streams.as_slice())
                    .map_err(|error| match error {
                        journal::ReserveError::Capacity { reason, records } => {
                            Admission::Stream { records, reason }
                        }
                        journal::ReserveError::Credit {
                            sent,
                            additional: added,
                        } => Admission::StreamCredit {
                            sent,
                            additional: added,
                        },
                    }) {
                    Ok(value) => value,
                    Err(error) => break 'packet Err(error.into()),
                };
            let demand = journals::Demand {
                controls: Count::new(controls.extent()),
                streams: Count::new(streams.extent()),
            };
            let next = match conn
                .egress
                .recovery
                .packet_journals
                .try_reserve(conn::Epoch::Application, number.protected(), demand)
                .map_err(|reason| Admission::Packet {
                    space: conn::Epoch::Application,
                    number: number.protected(),
                    controls: demand.controls,
                    streams: demand.streams,
                    reason,
                }) {
                Ok(value) => value,
                Err(error) => break 'packet Err(error.into()),
            };
            Some((pending, sent, next))
        } else {
            None
        };
        let prepared = match selected {
            Some(selected) => Some(
                match selected.try_prepare().map_err(|_| Admission::Crypto {
                    needed: 1,
                    reason: Reason::Full,
                }) {
                    Ok(value) => value,
                    Err(error) => break 'packet Err(error.into()),
                },
            ),
            None => None,
        };
        let padding = if CLOSE {
            0
        } else {
            Payload::padding(out.len() - body, width)
        };
        let end = out.len() + padding;
        let bytes = NonZero::<usize>::MIN.saturating_add(end - start + conn::TAG_LEN - 1);
        let amp = match target.admit(&conn.egress.activity, bytes) {
            Ok(value) => value,
            Err(error) => break 'packet Err(error.into()),
        };
        let pn = number.protected();
        let number = match conn::Epoch::Application
            .bind_mut(&mut conn.egress.recovery.spaces)
            .bind(number)
        {
            Ok(number) => number,
            Err(_) => break 'packet Ok(None),
        };
        let Some(key) = conn.handshake.keys.write() else {
            drop(number.release());
            break 'packet Ok(None);
        };
        let key = match key.permit().map_err(Admission::Protection) {
            Ok(value) => value,
            Err(error) => break 'packet Err(error.into()),
        };
        let number = number.begin();
        if padding != 0 {
            (match unsafe { out.fill_exact(padding, frame::TYPE_PADDING) } {
                Ok(value) => value,
                Err(never) => match never {},
            });
        }
        // SAFETY: the unchanged layout and initialized header/body belong to this root loan.
        let tag =
            match unsafe { output::raw::seal(key.key(), out.as_mut_slice(), &layout, start, end) }
                .map_err(Admission::Protection)
            {
                Ok(value) => value,
                Err(error) => break 'packet Err(error.into()),
            };
        let mut out = out.tail(&tag);
        // SAFETY: the same native seal and tag initialize this admitted sample.
        let number = match unsafe {
            output::raw::mask(key.key(), out.as_mut_slice(), &layout, start, number)
        }
        .map_err(Admission::Protection)
        {
            Ok(value) => value,
            Err(error) => break 'packet Err(error.into()),
        };
        Commit::commit(out);
        key.finish(&number);
        let done = INSPECT
            && controls
                .as_slice()
                .iter()
                .any(|record| record.kind() == frame::TYPE_HANDSHAKE_DONE);
        let crypto = prepared.map(Prepared::commit);
        let tx = Transmission::new(false, elicit, elicit);
        if let Some((pending, sent, next)) = admitted {
            // SAFETY: the same owner retains every frozen selection and all three admissions.
            unsafe {
                table::raw::record(
                    conn,
                    controls,
                    streams,
                    pending,
                    sent,
                    conn::Epoch::Application,
                    pn,
                    next,
                    tx,
                    now,
                    bytes.get() as u16,
                    crypto,
                )
            };
        }
        effects::commit::<DOMAIN, B, TRACKED, CLOSE, PTO, DATAGRAM>(
            conn,
            conn::Epoch::Application,
            ack,
            tx,
            bytes.get(),
            route,
            probe,
            number,
            amp,
            now,
        );
        Ok(Some((done, elicit, [0; RANGE])))
    };
    match result {
        Ok(Some((done, flight, range))) => {
            // SAFETY: the same writer completed native protection and packet publication.
            unsafe { O::publish(reserved, target, range) };
            if let Some(entry) = targets.first_mut() {
                *entry = target.address();
            }
            Ok(Some((done, flight)))
        }
        Ok(None) => {
            O::recycle(reserved);
            Ok(None)
        }
        Err(error) => {
            O::recycle(reserved);
            Err(error)
        }
    }
}

unsafe fn long<
    K: seals::LongKind,
    const CLOSE: bool,
    const PTO: bool,
    const ACK: bool,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    T: write::Commit,
    const C: usize,
    const S: usize,
    const RANGE: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    controls: &mut array::Vec<encode::Written, C>,
    streams: &mut array::Vec<journal::Entry, S>,
    mut out: write::raw::Spare<'_, 0, T>,
    target: &impl Destination,
    now: time::Instant,
) -> Result<Option<(bool, bool, [usize; RANGE])>, Admission> {
    let close = if CLOSE {
        let Some(close) = conn.egress.lifecycle.close() else {
            return Ok(None);
        };
        Some(close)
    } else {
        None
    };
    let Some((number, limit, elicits)) =
        fit::crypto::<K, PTO, DOMAIN, B, TRACKED>(conn, out.remaining() - target.overhead())
    else {
        return Ok(None);
    };
    if PTO && (!elicits || ACK) {
        return Ok(None);
    }
    let close = if let Some(close) = close {
        let Some((code, fixed)) = terminal::admit(close, K::SPACE, limit) else {
            return Ok(None);
        };
        Some((close, code, fixed))
    } else {
        None
    };
    let room = limit;
    let limit = limit.get();
    let prefix = target.prefix();
    let start = prefix.len();
    let fields = long::Fields {
        version: packet::QUIC_V1,
        dcid: conn.path.peer.id().as_ref_id(),
        scid: conn.path.local.cid(),
        token: if K::TYPE == packet::LONG_INITIAL {
            Some(conn.path.origin.initial())
        } else {
            None
        },
        packet_number: number.encoding(),
    };
    let head_max = fields.header_len::<K>(limit as u16);
    let body = start + head_max;
    *controls = array::Vec::new();
    *streams = array::Vec::new();
    let mut ack = numbers::AckCommit::NONE;
    let mut selected = None;
    let mut elicit = false;
    let flight;
    let plain = {
        // SAFETY: the original fit retains this exact L-byte body after the
        // tight maximum header. The uninitialized prefix is not part of Slice.
        let (_, storage) = unsafe { out.spare_parts() };
        let body = unsafe { slice::from_raw_parts_mut(storage.as_mut_ptr().add(body), limit) };
        let mut frames = write::raw::Slice::uninit(body);
        if let Some((close, code, fixed)) = close {
            // SAFETY: the original fit and truncation retain this complete close extent.
            unsafe {
                terminal::write_close(
                    close,
                    conn.peer.local,
                    &mut frames,
                    room,
                    fixed,
                    code,
                    K::SPACE,
                )
            }?;
            flight = false;
        } else if K::TYPE == packet::LONG_ZERO_RTT {
            if PTO {
                let mut work = conn.streams.state.transmit.deliveries.probe_work();
                while let Some(vacant) = streams.vacancy() {
                    let next = match unsafe {
                        log::probe(
                            &mut conn.streams.state.transmit,
                            &mut work,
                            vacant.as_slice(),
                            &mut frames,
                            limit,
                        )
                    } {
                        Ok(value) => value,
                        Err(never) => match never {},
                    };
                    let Some(probe) = next else { break };
                    vacant.insert(journal::Entry::Probe(probe));
                    elicit = true;
                }
                if !elicit {
                    if frames.as_ref().len() >= limit {
                        return Ok(None);
                    }
                    unsafe {
                        frame::raw::Writer::<false>::write(&mut frames, [&[frame::TYPE_PING]])
                    }?;
                }
                elicit = true;
            } else {
                unsafe {
                    conn.streams.state.transmit.write::<true, _, C, S>(
                        &mut conn.control,
                        &conn.path,
                        conn.peer.transport_params.is_none(),
                        controls,
                        streams,
                        conn.egress.recovery.packet_journals.pools.budget(),
                        &mut frames,
                        limit,
                        &mut elicit,
                    )
                }?;
            }
            if frames.as_ref().is_empty() {
                return Ok(None);
            }
            flight = true;
        } else {
            let end = if PTO { limit - 1 } else { limit };
            ack = if K::TYPE == packet::LONG_INITIAL {
                unsafe {
                    ack::append::<kind::Initial, ACK, _>(
                        &conn.receive.packet_numbers,
                        now,
                        &mut frames,
                        end,
                    )
                }?
            } else {
                unsafe {
                    ack::append::<kind::Handshake, ACK, _>(
                        &conn.receive.packet_numbers,
                        now,
                        &mut frames,
                        end,
                    )
                }?
            };
            let room = limit.saturating_sub(frames.as_ref().len());
            if PTO {
                selected = unsafe {
                    conn.handshake
                        .crypto
                        .write::<true, _>(K::SPACE, room, &mut frames)
                }?;
                if selected.is_none() {
                    unsafe {
                        frame::raw::Writer::<false>::write(&mut frames, [&[frame::TYPE_PING]])
                    }?;
                }
            } else if !ACK
                && elicits
                && conn
                    .egress
                    .recovery
                    .packet_journals
                    .has_room_for(K::SPACE, number.full(), 2)
            {
                selected = unsafe {
                    conn.handshake
                        .crypto
                        .write::<false, _>(K::SPACE, room, &mut frames)
                }?;
            }
            if !PTO && frames.as_ref().is_empty() {
                return Ok(None);
            }
            elicit = PTO || selected.is_some();
            let padded = K::TYPE == packet::LONG_INITIAL
                && (matches!(conn.peer.local, Initiator::Client) || elicit)
                && frames.as_ref().len() < limit;
            if padded {
                let needed = limit - frames.as_ref().len();
                unsafe { frames.fill_exact(needed, frame::TYPE_PADDING) }?;
            }
            flight = elicit || padded;
        }
        frames.len()
    };
    let tracked = !CLOSE
        && (flight
            || K::TYPE == packet::LONG_ZERO_RTT
            || !controls.is_empty()
            || !streams.is_empty()
            || selected.is_some());
    let admitted = if tracked {
        let (pending, sent) =
            journal::reserve(&mut conn.streams.state.transmit, streams.as_slice()).map_err(
                |error| match error {
                    journal::ReserveError::Capacity { reason, records } => {
                        Admission::Stream { records, reason }
                    }
                    journal::ReserveError::Credit {
                        sent,
                        additional: added,
                    } => Admission::StreamCredit {
                        sent,
                        additional: added,
                    },
                },
            )?;
        let demand = journals::Demand {
            controls: Count::new(controls.extent()),
            streams: Count::new(streams.extent()),
        };
        let next = conn
            .egress
            .recovery
            .packet_journals
            .try_reserve(K::SPACE, number.protected(), demand)
            .map_err(|reason| Admission::Packet {
                space: K::SPACE,
                number: number.protected(),
                controls: demand.controls,
                streams: demand.streams,
                reason,
            })?;
        Some((pending, sent, next))
    } else {
        None
    };
    let prepared = match selected {
        Some(selected) => Some(selected.try_prepare().map_err(|_| Admission::Crypto {
            needed: 1,
            reason: Reason::Full,
        })?),
        None => None,
    };
    let width = Width::from_pn(number.encoding());
    let padding = Payload::padding(plain, width);
    let payload = plain + padding;
    let layout = {
        // SAFETY: positive fit bound the exact fields and padded body to u16,
        // and this header region precedes the separately initialized body.
        let (_, storage) = unsafe { out.spare_parts() };
        let head = unsafe { slice::from_raw_parts_mut(storage.as_mut_ptr().add(start), head_max) };
        unsafe { fields.write::<K, RANGE>(head, payload as u16) }
    };
    let head = layout.pn_offset() + width.get();
    let offset = if RANGE == 0 { 0 } else { head_max - head };
    let at = start + offset;
    let bytes = NonZero::<usize>::MIN.saturating_add(head + payload + conn::TAG_LEN - 1);
    let amp = target.admit(&conn.egress.activity, bytes)?;
    let pn = number.protected();
    let number = match K::SPACE
        .bind_mut(&mut conn.egress.recovery.spaces)
        .bind(number)
    {
        Ok(number) => number,
        Err(_) => return Ok(None),
    };
    let Some(key) = K::write_key(&conn.handshake.keys) else {
        drop(number.release());
        return Ok(None);
    };
    let key = key.permit().map_err(Admission::Protection)?;
    let number = number.begin();
    // SAFETY: the body loan has ended and H <= Hmax. The regular source
    // retains its right-aligned header; GSO closes only an actual width gap.
    unsafe {
        let (len, storage) = out.spare_parts();
        let target = storage.as_mut_ptr().cast::<u8>();
        if RANGE != 0 && offset != 0 {
            target.write_bytes(0, offset);
        }
        target
            .add(offset)
            .copy_from_nonoverlapping(prefix.as_ptr(), start);
        if RANGE == 0 && head != head_max {
            ptr::copy(target.add(body), target.add(at + head), plain);
        }
        target
            .add(at + head + plain)
            .write_bytes(frame::TYPE_PADDING, padding);
        *len = (at + head + payload) as u32;
    }
    let end = out.len();
    // SAFETY: the same header layout binds this initialized packet and native key.
    let tag = unsafe { output::raw::seal(key, out.as_mut_slice(), &layout, at, end) }
        .map_err(Admission::Protection)?;
    // SAFETY: the same complete packet retains its admitted adjacent tag suffix.
    unsafe {
        let (len, storage) = out.spare_parts();
        storage
            .as_mut_ptr()
            .cast::<[u8; conn::TAG_LEN]>()
            .write(tag);
        *len += conn::TAG_LEN as u32;
    }
    let number = unsafe { output::raw::mask(key, out.as_mut_slice(), &layout, at, number) }
        .map_err(Admission::Protection)?;
    Commit::commit(out);
    let crypto = prepared.map(Prepared::commit);
    let tx = Transmission::new(K::TYPE == packet::LONG_ZERO_RTT, elicit, flight);
    if let Some((pending, sent, next)) = admitted {
        // SAFETY: the same owner retains the frozen selections and all admissions.
        unsafe {
            table::raw::record(
                conn,
                controls,
                streams,
                pending,
                sent,
                K::SPACE,
                pn,
                next,
                tx,
                now,
                bytes.get() as u16,
                crypto,
            )
        };
    }
    effects::commit::<DOMAIN, B, TRACKED, CLOSE, PTO, false>(
        conn,
        K::SPACE,
        ack,
        tx,
        bytes.get(),
        OutputRoute::ACTIVE,
        None,
        number,
        amp,
        now,
    );
    if !CLOSE
        && K::SPACE == conn::Epoch::Handshake
        && !conn.is_closing()
        && matches!(conn.peer.local, Initiator::Client)
        && conn.handshake.keys.long.initial().is_some()
    {
        conn.discard(conn::Epoch::Initial);
        conn.peer.reconcile.insert(conn::Effects::RECOVERY);
    }
    Ok(Some((false, flight, [offset; RANGE])))
}

pub(crate) fn try_pooled<'pool, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    mut packet: datagram::Packet<'pool>,
    now: time::Instant,
    max: usize,
    target: Peer,
) -> Result<datagram::Sealed<'pool>, SendFailure<datagram::Packet<'pool>>> {
    conn.mark(conn::Effects::TRANSMIT);

    let max = max.min(usize::from(target.max_payload().get()));
    if conn.is_closing() {
        return Err(SendFailure::Closed(packet));
    }
    let Some(limit) = conn.datagram_max_payload() else {
        return Err(SendFailure::Unsupported(packet));
    };
    if packet.len() > limit {
        return Err(SendFailure::TooLarge(packet));
    }
    let pto = match stage::prepare(conn, now) {
        Ok(pto) if !conn.is_closing() => pto,
        Ok(_) => {
            return Err(SendFailure::Closed(packet));
        }
        Err(error) => return Err(SendFailure::Admission(packet, error)),
    };
    let Some(max) = NonZero::new(max) else {
        return Err(SendFailure::Full(packet));
    };
    let Some(permit::Pooled::Ready(admitted)) = permit::pooled(conn, now, max) else {
        conn.streams.events.arm_retry();
        return Err(SendFailure::Full(packet));
    };
    let (phase, number, max) = admitted.into_parts();
    let max = max.get();
    let limit = max
        .saturating_sub(conn::TAG_LEN)
        .saturating_sub(1)
        .saturating_sub(packet.len());

    let outer = target.prefix();
    let prefix = &mut conn.scratch.frames;
    let dcid = *conn.path.peer.id();
    let needed = outer.len() + 1 + dcid.len() + usize::from(number.encoded_len());
    let mut encoded =
        match short::Ref::new(dcid.as_ref_id(), number.encoding(), phase).prefix(prefix, outer) {
            Ok(encoded) => encoded,
            Err(error) => {
                prefix.clear();
                return Err(SendFailure::Admission(
                    packet,
                    transmit::Admission::Payload {
                        error,
                        requested: needed,
                    },
                ));
            }
        };
    // SAFETY: this reference preserves Prefix's original checked writes.
    let ack = match unsafe {
        ack::append::<kind::OneRtt, false, _>(
            &conn.receive.packet_numbers,
            now,
            &mut (&mut encoded),
            limit,
        )
    } {
        Ok(ack) => ack,
        Err(error) => {
            prefix.clear();
            return Err(SendFailure::Admission(packet, error.into()));
        }
    };

    let layout = encoded.layout();
    let width = Width::from_pn(layout.encoding());
    let head = layout.pn_offset() + width.get();
    let plain = encoded.as_ref().len() - head + 1 + packet.len();
    let pad_len = Payload::padding(plain, width);
    let bytes = head + plain + pad_len + conn::TAG_LEN;
    if bytes > max {
        return Err(SendFailure::Admission(
            packet,
            transmit::Admission::Datagram(datagram::Error::Maximum {
                bytes,
                maximum: max,
            }),
        ));
    }
    let padding = [frame::TYPE_PADDING; header::SAMPLE_END - packet::TAG_LEN - 1];
    if let Err(error) = encoded.write_slices([&padding[..pad_len], &[0x30]]) {
        return Err(SendFailure::Admission(
            packet,
            transmit::Admission::Payload {
                error,
                requested: encoded.storage_len() + pad_len + 1,
            },
        ));
    }
    let (encoded, layout, overhead) = encoded.into_parts();
    let framed = match packet.lease.try_frame(encoded, conn::TAG_LEN) {
        Ok(framed) => framed,
        Err(error) => {
            return Err(SendFailure::Admission(
                packet,
                transmit::Admission::Datagram(datagram::Error::Storage(error)),
            ));
        }
    };
    prefix.clear();
    let pn = number.protected();
    let demand = journals::Demand {
        controls: Count::ZERO,
        streams: Count::ZERO,
    };
    let next =
        match conn
            .egress
            .recovery
            .packet_journals
            .try_reserve(conn::Epoch::Application, pn, demand)
        {
            Ok(next) => next,
            Err(reason) => {
                drop(framed);
                return Err(SendFailure::Admission(
                    packet,
                    transmit::Admission::Packet {
                        space: conn::Epoch::Application,
                        number: pn,
                        controls: Count::ZERO,
                        streams: Count::ZERO,
                        reason,
                    },
                ));
            }
        };
    let timer = match conn
        .egress
        .try_datagram(&conn.handshake.keys, &conn.peer, now, pto)
    {
        Ok(timer) => timer,
        Err(error) => {
            drop(framed);
            conn.fail_timing(error);
            return Err(SendFailure::Admission(packet, error.into()));
        }
    };
    let bytes = NonZero::<usize>::MIN.saturating_add(framed.len() - overhead - 1);
    let amp = match target.admit(&conn.egress.activity, bytes) {
        Ok(amp) => amp,
        Err(error) => {
            drop(framed);
            return Err(SendFailure::Admission(packet, error));
        }
    };
    let number = match conn::Epoch::Application
        .bind_mut(&mut conn.egress.recovery.spaces)
        .bind(number)
    {
        Ok(number) => number,
        Err(_) => {
            drop(framed);
            return Err(SendFailure::Full(packet));
        }
    };
    let Some(key) = conn.handshake.keys.write() else {
        drop(number.release());
        drop(framed);
        return Err(SendFailure::Full(packet));
    };
    let key = key.permit().map_err(SendFailure::Crypto)?;
    let end = framed.payload_end();
    framed.join();
    let number = number.begin();
    let wire = packet.lease.as_mut_slice();
    // SAFETY: the same owner retains its admitted header/body/tag extent.
    let tag = unsafe { output::raw::seal(key.key(), wire, &layout, overhead, end) }
        .map_err(SendFailure::Crypto)?;
    // SAFETY: the original frame admitted retained TAG_LEN bytes at end.
    unsafe {
        wire.as_mut_ptr()
            .add(end)
            .cast::<[u8; packet::TAG_LEN]>()
            .write(tag);
    }
    // SAFETY: that same key sealed these bytes and the tag initializes the sample.
    let number = unsafe { output::raw::mask(key.key(), wire, &layout, overhead, number) }
        .map_err(SendFailure::Crypto)?;
    key.finish(&number);
    let tx = Transmission::new(false, true, true);
    // SAFETY: the same Machine retains this packet-table admitted. This
    // pooled producer has no stream, control or CRYPTO selections.
    unsafe {
        table::raw::record::<DOMAIN, B, TRACKED, 0, 0>(
            conn,
            &mut array::Vec::new(),
            &mut array::Vec::new(),
            0,
            0,
            conn::Epoch::Application,
            pn,
            next,
            tx,
            now,
            bytes.get() as u16,
            None,
        )
    };
    effects::commit::<DOMAIN, B, TRACKED, false, false, false>(
        conn,
        conn::Epoch::Application,
        ack,
        tx,
        bytes.get(),
        OutputRoute::ACTIVE,
        None,
        number,
        amp,
        now,
    );
    conn.egress.recovery.timer = timer;
    Ok(datagram::Sealed {
        lease: packet.lease,
    })
}

pub(in crate::conn) fn admit<P>(
    activity: &Activity,

    bytes: NonZero<usize>,
    overhead: usize,
) -> Result<AmpSent, Admission<P>> {
    activity
        .plan_amp(bytes, overhead)
        .map_err(|error| match error {
            AmpError::Inner => Admission::Amplification { bytes },
            AmpError::Outer => Admission::OuterAmplification { bytes, overhead },
        })
}
