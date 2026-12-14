use crate::conn::output::transmit::packet::{
    records,
    seals::{self, sealed},
};
use crate::conn::output::{
    Allowance, Count,
    control::{self, encode},
    journals::{self, Transmission},
    transmit::{
        Admission, Error,
        builder::{self, ack},
    },
};
use crate::conn::wire::{
    crypto::tx::stores::table::prepared::Prepared,
    packet::{self, Destination, PacketBuffer},
};
use crate::runtime::mux::router::routing::issuer::Mint;
use crate::{
    conn,
    proto::recovery::{numbers, pmtud},
    security::crypto,
    stream,
    wire::{
        frame,
        packet::{
            LONG_HANDSHAKE, LONG_INITIAL, LONG_ZERO_RTT,
            header::{Payload, widths::Width},
            kind, short,
        },
    },
};
use o3::{base::Either, buffer::bytes::scope::Publish};
use std::{num::NonZero, time};

pub(in crate::conn::output::transmit) fn try_close<
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    O: packet::Sink<RANGE>,
    const RANGE: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    sink: &mut O,
    active: &O::Destination,
    now: time::Instant,
    packets: usize,
    mtu: usize,
) -> Result<(), Error> {
    if conn.protocol.egress.lifecycle.deadline.is_none() {
        conn.try_terminal(now).map_err(Error::Timing)?;
    }
    let protocol = &conn.protocol;
    if packets != 0
        && protocol.egress.lifecycle.close().is_some()
        && let Some(max) = protocol.egress.activity.limit(&protocol.path.address, mtu)
        && emit::<false, 0, true, false, false, false, 0, 0, _, _, _, _, _, _, 0>(
            conn,
            sink,
            active,
            now,
            max,
            ([], [], &mut ()),
        )?
        .is_some()
    {
        sink.try_record()?;
    }
    Ok(())
}

pub(in crate::conn::output::transmit) fn emit<
    const LONG: bool,
    const TYPE: u8,
    const CLOSE: bool,
    const PTO: bool,
    const ACK: bool,
    const DATAGRAM: bool,
    const C: usize,
    const S: usize,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    O: packet::Sink<RANGE>,
    const RANGE: usize,
    const P: usize,
    const N: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    sink: &mut O,
    active: &O::Destination,
    now: time::Instant,
    maximum: usize,
    (probes, chosen, mint): ([pmtud::Probe; P], [numbers::Packet; N], &mut impl Mint),
) -> Result<Option<(bool, bool)>, Admission> {
    let path = &conn.protocol.path;
    let (route, cid, maximum, selected) = if O::GSO
        || (PTO
            && N != 0
            && matches!(
                conn.protocol.egress.recovery.probe.allowance,
                Allowance::One(_)
            )) {
        path.output_route::<false, 0>(&conn.protocol.control, maximum, &[])
    } else {
        path.output_route::<PTO, N>(&conn.protocol.control, maximum, &chosen)
    };
    let routed = selected.and_then(O::Destination::routed);
    let target = routed.as_ref().unwrap_or(active);
    let overhead = target.overhead();
    let outer = maximum.min(target.max_payload().get().into()) as u16 + overhead as u16;
    let recovery = &mut conn.protocol.egress.recovery;
    let space = conn::Epoch::Application.bind(&recovery.spaces);
    let owner = &mut recovery.packet_journals;
    let journal = if DATAGRAM {
        let Some(admitted) = owner.datagram(space) else {
            return Ok(None);
        };
        Either::Left(admitted)
    } else {
        Either::Right(owner)
    };
    let Some(mut reserved) = sink.reserve(outer, overhead)? else {
        return Ok(None);
    };
    let result = 'packet: {
        let (out, room) = reserved.writer(overhead);
        let keys = &conn.protocol.handshake.keys;
        let Some(key) = (if CLOSE || !LONG { keys.write() } else { None }) else {
            let packet = (out, room);
            break 'packet if CLOSE || (LONG && TYPE == LONG_HANDSHAKE) {
                sealed::write_kind::<kind::Handshake, CLOSE, PTO, ACK, O, RANGE, _, _, _, C, S>(
                    conn, packet, target, now,
                )
            } else if LONG && TYPE == LONG_INITIAL {
                sealed::write_kind::<kind::Initial, CLOSE, PTO, ACK, O, RANGE, _, _, _, C, S>(
                    conn, packet, target, now,
                )
            } else if LONG && TYPE == LONG_ZERO_RTT {
                sealed::write_kind::<kind::ZeroRtt, CLOSE, PTO, ACK, O, RANGE, _, _, _, C, S>(
                    conn, packet, target, now,
                )
            } else {
                Ok(None)
            };
        };
        let probe = probes.first().copied();
        let (number, journal) = match journal {
            Either::Left((number, entry)) => (number, Either::Left(entry)),
            Either::Right(table) => {
                let Some(number) = chosen.into_iter().next().or_else(|| space.next()) else {
                    break 'packet Ok(None);
                };
                (number, Either::Right(table))
            }
        };
        let prefix = target.prefix();
        let start = prefix.len();
        let header = short::Unsealed::new(
            prefix,
            cid.as_ref_id(),
            number.encoding(),
            key.is_key_phase(),
        );
        let written = header.len();
        if let Some(probe) = probe
            && (probe.get() > room || probe.get() < written - start + conn::TAG_LEN + 1)
        {
            break 'packet Ok(None);
        }
        let closing = if CLOSE {
            let Some(close) = conn.protocol.egress.lifecycle.close().and_then(|close| {
                let limit = out.remaining().checked_sub(written + conn::TAG_LEN)?;
                builder::Close::admit(close, conn::Epoch::Application, NonZero::new(limit)?)
            }) else {
                break 'packet Ok(None);
            };
            Some(close)
        } else {
            None
        };
        let layout = header.layout();
        let width = Width::from_pn(layout.encoding());
        let minimum = written + Payload::new(1, width).get();
        let Ok(mut out) = out.try_tail::<{ conn::TAG_LEN }>(minimum) else {
            break 'packet Ok(None);
        };
        let recorded = (!PTO && N != 0) || P != 0;
        let carrier = match journal {
            Either::Right(table) if recorded => {
                match table.vacant::<kind::OneRtt>(number.protected(), 1) {
                    Ok(entry) => Either::Left(entry),
                    Err(_) => break 'packet Ok(None),
                }
            }
            journal => journal,
        };
        header.write(&mut out);
        let mut packet = records::Frames::<C, S>::new(&mut conn.scratch.frames);
        let body = out.len();
        let limit = body + out.remaining();
        let mut ack = numbers::AckCommit::NONE;
        let mut elicit = false;
        let mut selected = None;
        let mut fresh = 0;
        let mut done = false;
        let (track, capacity) = match &carrier {
            Either::Left(entry) if N != 0 => (true, entry.budget()),
            _ => (false, journals::Demand::ZERO),
        };
        match (|| -> Result<bool, Admission> {
            let controls = &mut packet.controls;
            let streams = &mut packet.streams;
            if let Some(close) = closing {
                close.write(&mut out);
            } else {
                if N != 0 && route.path().is_some() {
                    let records = if PTO {
                        Count::limit(C)
                    } else {
                        capacity.controls
                    };
                    if encode::ready::<{ control::PATH_RESPONSE }, false, _, C>(
                        &conn.protocol.control,
                        controls,
                        records,
                        (&mut conn.protocol.path, &mut ()),
                        route,
                        &mut out,
                        &mut elicit,
                    )?
                    .is_continue()
                    {
                        let _ = encode::ready::<{ control::PATH_CHALLENGE }, false, _, C>(
                            &conn.protocol.control,
                            controls,
                            records,
                            (&mut conn.protocol.path, &mut ()),
                            route,
                            &mut out,
                            &mut elicit,
                        )?;
                    }
                } else {
                    let datagram = if DATAGRAM {
                        let Some(data) = conn.protocol.egress.datagrams.pending_datagrams.front()
                        else {
                            return Ok(false);
                        };
                        Some(data)
                    } else {
                        None
                    };
                    let ack_end = if let Some(probe) = probe {
                        start + probe.get() - (conn::TAG_LEN + 1)
                    } else if let Some(data) = datagram {
                        limit.saturating_sub(Payload::new(data.len() + 1, width).get())
                    } else if PTO {
                        limit.saturating_sub(1)
                    } else {
                        limit
                    };
                    ack = ack::write::<kind::OneRtt, ACK, _>(
                        &conn.receive.packet_numbers,
                        now,
                        &mut out,
                        ack_end,
                    );
                    if P != 0 {
                        let padding = ack_end - out.len();
                        frame::Writer::write(&mut out, [&[frame::TYPE_PING]]);
                        frame::Writer::pad(&mut out, padding);
                        elicit = true;
                    } else if let Some(data) = datagram {
                        elicit = out.len() <= ack_end;
                        if elicit {
                            let padding =
                                Payload::padding(out.len() - body + data.len() + 1, width);
                            frame::Writer::pad(&mut out, padding);
                            frame::Writer::write(&mut out, [&[frame::TYPE_DATAGRAM], data]);
                        }
                    } else if PTO {
                        selected = conn.protocol.handshake.crypto.write::<true, _>(
                            conn::Epoch::Application,
                            limit.saturating_sub(out.len()),
                            &mut out,
                        );
                        elicit = selected.is_some();
                        encode::probes(
                            &conn.protocol.control,
                            controls,
                            &conn.protocol.path,
                            &mut out,
                            &mut elicit,
                        );
                        if seals::probe(
                            &mut conn.streams.state.transmit,
                            streams,
                            &mut out.slice(),
                            limit,
                            elicit,
                        )
                        .is_break()
                        {
                            return Ok(false);
                        }
                        elicit = true;
                    } else if N != 0 {
                        let control = track && conn.protocol.control.storage.has_sendable();
                        if control {
                            let _ = encode::ready::<{ control::PREFIX }, false, _, C>(
                                &conn.protocol.control,
                                controls,
                                capacity.controls,
                                (&mut conn.protocol.path, &mut ()),
                                route,
                                &mut out,
                                &mut elicit,
                            )?;
                        }
                        if track {
                            selected = conn.protocol.handshake.crypto.write::<false, _>(
                                conn::Epoch::Application,
                                limit.saturating_sub(out.len()),
                                &mut out,
                            );
                        }
                        elicit |= selected.is_some();
                        if control
                            && encode::ready::<{ control::PATH_RESPONSE }, true, _, C>(
                                &conn.protocol.control,
                                controls,
                                capacity.controls,
                                (&mut conn.protocol.path, &mut ()),
                                route,
                                &mut out,
                                &mut elicit,
                            )?
                            .is_continue()
                            && encode::ready::<{ control::PATH_CHALLENGE }, true, _, C>(
                                &conn.protocol.control,
                                controls,
                                capacity.controls,
                                (&mut conn.protocol.path, &mut ()),
                                route,
                                &mut out,
                                &mut elicit,
                            )?
                            .is_continue()
                        {
                            let _ = encode::ready::<{ control::SUFFIX }, false, _, C>(
                                &conn.protocol.control,
                                controls,
                                capacity.controls,
                                (&mut conn.protocol.path, mint),
                                route,
                                &mut out,
                                &mut elicit,
                            )?;
                        }
                        if track {
                            done = controls.as_slice().iter().any(encode::Written::is_done);
                            let extras =
                                usize::from(ack.is_included()) + usize::from(selected.is_some());
                            fresh = conn.streams.state.transmit.write::<false, _, C, S>(
                                &mut conn.protocol.control,
                                false,
                                &mut packet,
                                extras,
                                capacity,
                                &mut out.slice(),
                            )?;
                            elicit |= !packet.streams.is_empty()
                                || !packet.selected.is_empty()
                                || !packet.controls.is_empty();
                        }
                    }
                }
                if (!PTO || N != 0) && P == 0 && out.len() == body {
                    return Ok(false);
                }
            }
            Ok(true)
        })() {
            Ok(true) => {}
            Ok(false) => break 'packet Ok(None),
            Err(error) => break 'packet Err(error),
        }
        if O::GSO && !PTO && !DATAGRAM && !CLOSE && P == 0 && elicit && out.len() < limit {
            out.fill(frame::TYPE_PADDING);
        }
        if packet
            .controls
            .as_slice()
            .iter()
            .any(encode::Written::is_path)
        {
            let padded = builder::short_for(pmtud::BASE_PMTU as usize, body - start, width);
            if route.path().is_none()
                && limit - body < padded
                && conn
                    .protocol
                    .egress
                    .activity
                    .limit(&conn.protocol.path.address, pmtud::BASE_PMTU as usize)
                    .is_some_and(|limit| limit >= pmtud::BASE_PMTU as usize)
            {
                break 'packet Ok(None);
            }
            let end = body + padded.min(limit - body);
            if out.len() < end {
                let needed = end - out.len();
                frame::Writer::pad(&mut out, needed);
            }
        }
        let admitted = if elicit {
            let pn = number.protected();
            match packet.reserve(&mut conn.streams.state.transmit, carrier, pn, fresh) {
                Ok(record) => Some(record),
                Err(error) => break 'packet Err(error),
            }
        } else {
            None
        };
        let prepared = match records::prepare(selected) {
            Ok(prepared) => prepared,
            Err(error) => break 'packet Err(error),
        };
        let padding = if CLOSE {
            0
        } else {
            Payload::padding(out.len() - body, width)
        };
        let end = out.len() + padding;
        let bytes = NonZero::<u16>::MIN.saturating_add((end - start + conn::TAG_LEN - 1) as u16);
        let amp = match target.admit(&conn.protocol.egress.activity, bytes.into()) {
            Ok(amp) => amp,
            Err(error) => break 'packet Err(error),
        };
        let number = match conn::Epoch::Application
            .bind_mut(&mut recovery.spaces)
            .bind(number)
        {
            Ok(number) => number,
            Err(_) => break 'packet Ok(None),
        };
        let key = match key.permit() {
            Ok(key) => key,
            Err(error) => break 'packet Err(Admission::Protection(error)),
        };
        let number = number.begin();
        if padding != 0 {
            frame::Writer::pad(&mut out, padding);
        }
        let sealed = crypto::draft(out, start, layout.pn_offset(), bytes)
            .and_then(|draft| key.key().protect(draft, number));
        let (out, number) = match sealed {
            Ok(value) => value,
            Err(error) => break 'packet Err(Admission::Protection(error)),
        };
        Publish::publish(out);
        key.finish(&number);
        let crypto = prepared.map(Prepared::commit);
        let sent =
            journals::Sent::sealed(number, Transmission::new(false, elicit, elicit), bytes, now);
        if let Some((record, totals)) = admitted {
            record.commit(
                (&mut conn.protocol.control, &mut conn.protocol.path),
                &mut conn.streams.state,
                &mut packet,
                totals,
                &sent,
                crypto,
            );
        }
        sent.commit::<kind::OneRtt, _, _, _, CLOSE, PTO, DATAGRAM>(conn, ack, route, probe, amp);
        Ok(Some((done, elicit, [0; RANGE])))
    };
    if let Ok(Some((done, flight, range))) = result {
        O::try_publish(reserved, target, range).map_err(Admission::EmptyPacket)?;
        return Ok(Some((done, flight)));
    }
    O::recycle(reserved);
    result.and(Ok(None))
}
