use crate::conn::output::transmit::packet::{records, seals};
use crate::conn::output::{
    control::{self, encode},
    journals::{self, Transmission},
    transmit::{Admission, builder},
};
use crate::conn::stream::state::transmit::log::{self, RetryWork, journal};
use crate::conn::wire::{
    crypto::tx::stores::table::prepared::Prepared,
    packet::{self, Destination},
};
use crate::{
    conn,
    proto::recovery::{numbers, pmtud},
    security::crypto,
    stream,
    wire::{
        frame,
        packet::{
            header::{Payload, widths::Width},
            kind, short,
        },
    },
};
use o3::{
    base::Either,
    buffer::{self, write::Commit},
};
use std::{num::NonZero, slice, time};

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
    O: packet::raw::Sink<RANGE>,
    const RANGE: usize,
    const P: usize,
    const N: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    sink: &mut O,
    active: &O::Destination,
    now: time::Instant,
    maximum: usize,
    (probes, chosen): ([pmtud::Probe; P], [numbers::Packet; N]),
) -> Result<Option<(bool, bool)>, Admission> {
    let path = &conn.protocol.path;
    let (route, cid, maximum, selected) = if O::GSO {
        path.output_route(&conn.protocol.control, maximum, &[])
    } else {
        path.output_route(&conn.protocol.control, maximum, &chosen)
    };
    let routed = selected.and_then(O::Destination::routed);
    let target = routed.as_ref().unwrap_or(active);
    let outer = maximum.min(target.max_payload().get().into()) as u32 + target.overhead() as u32;
    let recovery = &mut conn.protocol.egress.recovery;
    let space = conn::Epoch::Application.bind(&recovery.spaces);
    let owner = &mut recovery.packet_journals;
    let (queued, vacant, table) = if DATAGRAM {
        let Some((number, entry)) = owner.datagram(space) else {
            return Ok(None);
        };
        (Some(number), Some(entry), None)
    } else {
        (None, None, Some(owner))
    };
    let Some(mut reserved) = sink.reserve(outer, target.overhead())? else {
        return Ok(None);
    };
    let result = 'packet: {
        let keys = &conn.protocol.handshake.keys;
        let Some(key) = (if CLOSE || !LONG { keys.write() } else { None }) else {
            // SAFETY: the destination and outer extent belong to this reservation.
            break 'packet unsafe {
                seals::raw::write::<LONG, TYPE, CLOSE, PTO, ACK, O, RANGE, _, _, _, C, S>(
                    conn,
                    &mut reserved,
                    outer,
                    target,
                    now,
                )
            };
        };
        // SAFETY: key selection succeeded after the original native reservation.
        let out = unsafe { O::out(&mut reserved, outer) };
        let probe = probes.first().copied();
        let number = queued
            .or(chosen.into_iter().next())
            .or_else(|| space.next());
        let Some(number) = number else {
            break 'packet Ok(None);
        };
        let prefix = target.prefix();
        let start = prefix.len();
        let header = short::Ref::new(
            prefix,
            cid.as_ref_id(),
            number.encoding(),
            key.is_key_phase(),
        );
        let written = buffer::raw::Initializer::len(&header);
        if let Some(probe) = probe
            && (table
                .as_ref()
                .is_none_or(|table| !table.can_append(conn::Epoch::Application, space.next_pn, 1))
                || probe.get() > out.remaining() - target.overhead()
                || probe.get() < written - start + conn::TAG_LEN + 1)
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
        // SAFETY: the same empty suffix admits this prefix, header, minimum body and tag.
        unsafe {
            let (len, spare) = out.spare_parts();
            buffer::raw::Initializer::initialize(
                header,
                slice::from_raw_parts_mut(spare.as_mut_ptr(), written),
            );
            *len += written as u32;
        }
        let mut packet = records::Frames::<C, S>::new(&mut conn.scratch.frames);
        let body = out.len();
        let limit = body + out.remaining();
        let mut ack = numbers::AckCommit::NONE;
        let mut elicit = false;
        let mut selected = None;
        let mut fresh = 0;
        let mut done = false;
        let carrier = table.and_then(|table| {
            if N == 0 {
                return Some(Either::Right(table));
            }
            let entry = table.vacant::<kind::OneRtt>(number.protected(), 1).ok()?;
            Some(Either::Left(entry))
        });
        let (track, capacity) = match &carrier {
            Some(Either::Left(entry)) => (true, entry.budget()),
            _ => (false, journals::Demand::ZERO),
        };
        match (|| -> Result<bool, Admission> {
            let controls = &mut packet.controls;
            let streams = &mut packet.streams;
            if let Some(close) = closing {
                // SAFETY: this native packet retains the close's admitted extent.
                unsafe { builder::raw::close(close, &mut out) }?;
            } else {
                if N != 0 && route.path().is_some() {
                    if encode::ready::<{ control::PATH_RESPONSE }, false, _, C>(
                        &conn.protocol.control,
                        controls,
                        capacity.controls,
                        &conn.protocol.path,
                        route,
                        &mut out,
                        &mut elicit,
                    )
                    .is_continue()
                    {
                        let _ = encode::ready::<{ control::PATH_CHALLENGE }, false, _, C>(
                            &conn.protocol.control,
                            controls,
                            capacity.controls,
                            &conn.protocol.path,
                            route,
                            &mut out,
                            &mut elicit,
                        );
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
                    // SAFETY: this bound leaves the reserved PING, DATAGRAM or probe padding
                    // in the same packet. Only the ACK-only batch operation requires a due ACK.
                    ack = unsafe {
                        builder::raw::ack::<kind::OneRtt, ACK, _>(
                            &conn.receive.packet_numbers,
                            now,
                            &mut out,
                            ack_end,
                        )
                    }?;
                    if P != 0 {
                        let padding = ack_end - out.len();
                        unsafe {
                            frame::raw::Writer::<false>::write(&mut out, [&[frame::TYPE_PING]])?;
                            encode::raw::Transaction::pad(&mut out, padding);
                        }
                        elicit = true;
                    } else if let Some(data) = datagram {
                        elicit = out.len() <= ack_end;
                        if elicit {
                            let padding =
                                Payload::padding(out.len() - body + data.len() + 1, width);
                            // SAFETY: the admitted space includes padding and the complete DATAGRAM.
                            unsafe {
                                encode::raw::Transaction::pad(&mut out, padding);
                                frame::raw::Writer::<false>::write(
                                    &mut out,
                                    [&[frame::TYPE_DATAGRAM], data],
                                )?;
                            }
                        }
                    } else if PTO {
                        selected = unsafe {
                            conn.protocol.handshake.crypto.write::<true, _>(
                                conn::Epoch::Application,
                                limit.saturating_sub(out.len()),
                                &mut out,
                            )
                        }?;
                        elicit = selected.is_some();
                        encode::probes(
                            &conn.protocol.control,
                            controls,
                            &conn.protocol.path,
                            &mut out,
                            &mut elicit,
                        );
                        if !unsafe {
                            seals::raw::probe(
                                &mut conn.streams.state.transmit,
                                streams,
                                &mut out,
                                limit,
                                elicit,
                            )
                        }? {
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
                                &conn.protocol.path,
                                route,
                                &mut out,
                                &mut elicit,
                            );
                        }
                        if track {
                            selected = unsafe {
                                conn.protocol.handshake.crypto.write::<false, _>(
                                    conn::Epoch::Application,
                                    limit.saturating_sub(out.len()),
                                    &mut out,
                                )
                            }?;
                        }
                        elicit |= selected.is_some();
                        if control
                            && encode::ready::<{ control::PATH_RESPONSE }, true, _, C>(
                                &conn.protocol.control,
                                controls,
                                capacity.controls,
                                &conn.protocol.path,
                                route,
                                &mut out,
                                &mut elicit,
                            )
                            .is_continue()
                            && encode::ready::<{ control::PATH_CHALLENGE }, true, _, C>(
                                &conn.protocol.control,
                                controls,
                                capacity.controls,
                                &conn.protocol.path,
                                route,
                                &mut out,
                                &mut elicit,
                            )
                            .is_continue()
                        {
                            let _ = encode::ready::<{ control::SUFFIX }, false, _, C>(
                                &conn.protocol.control,
                                controls,
                                capacity.controls,
                                &conn.protocol.path,
                                route,
                                &mut out,
                                &mut elicit,
                            );
                        }
                        let mut left = conn::RECOVERY_STREAM_LIMIT;
                        let mut work = RetryWork::new(&mut left);
                        while track
                            && streams.len() < usize::from(capacity.streams.get())
                            && let Some(vacant) = streams.vacancy()
                        {
                            let next = unsafe {
                                log::raw::Scan::retry(
                                    &mut conn.streams.state.transmit,
                                    &mut work,
                                    vacant.as_slice(),
                                    &mut out,
                                    limit,
                                )
                            }?;
                            let Some(retry) = next else { break };
                            vacant.insert(journal::Entry::Retry(retry));
                            elicit = true;
                        }
                        if track {
                            done = controls.as_slice().iter().any(encode::Written::is_done);
                            let extras = usize::from(ack.is_included())
                                + usize::from(selected.is_some())
                                + usize::from(done && conn.protocol.path.origin.issued().is_some());
                            fresh = unsafe {
                                conn.streams.state.transmit.write::<false, _, C, S>(
                                    &mut conn.protocol.control,
                                    false,
                                    &mut packet,
                                    extras,
                                    capacity,
                                    &mut out,
                                )
                            }?;
                            elicit |= !packet.selected.is_empty() || !packet.controls.is_empty();
                        }
                    }
                }
                if !PTO && P == 0 && out.len() == body {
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
                    .limit(&path.address, pmtud::BASE_PMTU as usize)
                    .is_some_and(|limit| limit >= pmtud::BASE_PMTU as usize)
            {
                break 'packet Ok(None);
            }
            let end = body + padded.min(limit - body);
            if out.len() < end {
                let needed = end - out.len();
                // SAFETY: the admitted path padding fits the same reserved extent.
                unsafe { encode::raw::Transaction::pad(&mut out, needed) };
            }
        }
        let admitted = if !CLOSE
            && (elicit
                || !packet.controls.is_empty()
                || !packet.streams.is_empty()
                || selected.is_some()
                || P != 0)
        {
            let pn = number.protected();
            let record = if let Some(entry) = vacant {
                records::packet(entry, pn).map(|record| (record, (0, 0)))
            } else if let Some(carrier) = carrier {
                packet.reserve(&mut conn.streams.state.transmit, carrier, pn, fresh)
            } else {
                unreachable!("journal")
            };
            match record {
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
            .bind_mut(&mut conn.protocol.egress.recovery.spaces)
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
            // SAFETY: the admitted packet retains this padding before the tag.
            unsafe { encode::raw::Transaction::pad(&mut out, padding) };
        }
        // SAFETY: this reservation retains the exact initialized header/body and tag extent.
        let sealed =
            unsafe { crypto::raw::seal(key.key(), out.as_mut_slice(), &layout, start, end) }
                .and_then(|tag| {
                    let mut out = out.tail(&tag);
                    // SAFETY: the same key sealed this body and the tag initializes the sample.
                    let number = unsafe {
                        crypto::raw::mask(key.key(), out.as_mut_slice(), &layout, start, number)
                    }?;
                    Commit::commit(out);
                    Ok(number)
                });
        let number = match sealed {
            Ok(number) => number,
            Err(error) => break 'packet Err(Admission::Protection(error)),
        };
        key.finish(&number);
        let crypto = prepared.map(Prepared::commit);
        let sent =
            journals::Packet::sealed(number, Transmission::new(false, elicit, elicit), bytes, now);
        if let Some((record, totals)) = admitted {
            // SAFETY: the same owner retains every frozen selection and all three admissions.
            unsafe {
                record.commit(
                    &mut conn.protocol,
                    &mut conn.streams.state,
                    &mut packet,
                    totals,
                    &sent,
                    crypto,
                )
            };
        }
        sent.commit::<kind::OneRtt, _, _, _, CLOSE, PTO, DATAGRAM>(conn, ack, route, probe, amp);
        Ok(Some((done, elicit, [0; RANGE])))
    };
    if let Ok(Some((done, flight, range))) = result {
        // SAFETY: this reservation completed protection and packet publication.
        unsafe { O::publish(reserved, target, range) };
        return Ok(Some((done, flight)));
    }
    O::recycle(reserved);
    result.and(Ok(None))
}
