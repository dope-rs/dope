use crate::conn::output::transmit::packet::records::{self, Record};
use crate::conn::output::{
    Count,
    control::{
        self,
        encode::{self, Transaction as _},
    },
    journals::{self, Transmission},
    transmit::{
        Admission,
        builder::{self, ack},
        effects, permit,
    },
};
use crate::conn::stream::state::transmit::{
    self,
    log::{self, RetryWork, journal},
};
use crate::conn::wire::{
    crypto::tx::stores::table::prepared::Prepared,
    packet::{self, Destination},
    path::OutputRoute,
};
use crate::{
    conn,
    proto::recovery::{numbers, pmtud},
    security::crypto,
    stream,
    wire::{
        frame,
        packet::{
            header::{self, Payload, widths::Width},
            kind,
        },
    },
};
use o3::{
    buffer::write::{self, Commit},
    depot::array,
};
use std::{num::NonZero, time};

/// The initialized header and all body extents belong to this same reserved packet.
pub(super) unsafe fn seal<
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
    const RANGE: usize,
    O: packet::raw::Sink<RANGE>,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    mut out: write::raw::Spare<'_, { conn::TAG_LEN }, O::Target>,
    controls: &mut array::Vec<encode::Written, C>,
    streams: &mut array::Vec<journal::Entry, S>,
    target: &O::Destination,
    now: time::Instant,
    layout: header::Layout<kind::OneRtt>,
    width: Width,
    number: numbers::Packet,
    route: OutputRoute,
    probe: Option<pmtud::Probe>,
    space: usize,
    start: usize,
    body: usize,
    limit: usize,
) -> Result<Option<(bool, bool, [usize; RANGE])>, Admission> {
    let mut ack = numbers::AckCommit::NONE;
    let mut elicit = false;
    let mut selected = None;
    let mut fresh = 0;
    let mut done = false;
    if !CLOSE {
        if probe.is_some() {
            let end = body + space;
            // SAFETY: the original PMTU fit leaves one PING byte after this ACK extent.
            ack = unsafe {
                ack::append::<kind::OneRtt, false, _>(
                    &conn.receive.packet_numbers,
                    now,
                    &mut out,
                    end,
                )
            }?;
            let padding = end - out.len();
            unsafe {
                frame::raw::Writer::<false>::write(&mut out, [&[frame::TYPE_PING]])?;
                out.fill_exact(padding, frame::TYPE_PADDING)?;
            }
            elicit = true;
        } else if DATAGRAM {
            let Some(data) = conn.egress.datagrams.pending_datagrams.front() else {
                return Ok(None);
            };
            let needed = Payload::new(data.len() + 1, width).get();
            ack = unsafe {
                ack::append::<kind::OneRtt, false, _>(
                    &conn.receive.packet_numbers,
                    now,
                    &mut out,
                    limit.saturating_sub(needed),
                )
            }?;
            elicit = needed <= limit.saturating_sub(out.len());
            if elicit {
                let plain = out.len() - body + data.len() + 1;
                let padding = Payload::padding(plain, width);
                // SAFETY: this DATAGRAM admitted includes its padding and complete payload.
                unsafe {
                    out.fill_exact(padding, frame::TYPE_PADDING)?;
                    frame::raw::Writer::<false>::write(&mut out, [&[frame::TYPE_DATAGRAM], data])?;
                }
            }
            if out.len() == body {
                return Ok(None);
            }
        } else if ACK {
            if PTO {
                return Ok(None);
            }
            ack = unsafe {
                ack::append::<kind::OneRtt, true, _>(
                    &conn.receive.packet_numbers,
                    now,
                    &mut out,
                    limit,
                )
            }?;
            if out.len() == body {
                return Ok(None);
            }
        } else if PTO {
            ack = unsafe {
                ack::append::<kind::OneRtt, false, _>(
                    &conn.receive.packet_numbers,
                    now,
                    &mut out,
                    limit.saturating_sub(1),
                )
            }?;
            selected = unsafe {
                conn.handshake.crypto.write::<true, _>(
                    conn::Epoch::Application,
                    limit.saturating_sub(out.len()),
                    &mut out,
                )
            }?;
            elicit = selected.is_some();
            encode::probes(
                &conn.control,
                controls,
                &conn.path,
                &mut out,
                limit,
                &mut elicit,
            )?;
            if !unsafe {
                self::probe(
                    &mut conn.streams.state.transmit,
                    streams,
                    &mut out,
                    limit,
                    elicit,
                )
            }? {
                return Ok(None);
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
                if !encode::ready::<{ control::PATH_RESPONSE }, false, _, C>(
                    &conn.control,
                    controls,
                    capacity.controls,
                    &conn.path,
                    route,
                    &mut out,
                    limit,
                    &mut elicit,
                )? {
                    encode::ready::<{ control::PATH_CHALLENGE }, false, _, C>(
                        &conn.control,
                        controls,
                        capacity.controls,
                        &conn.path,
                        route,
                        &mut out,
                        limit,
                        &mut elicit,
                    )?;
                }
            } else {
                ack = unsafe {
                    ack::append::<kind::OneRtt, false, _>(
                        &conn.receive.packet_numbers,
                        now,
                        &mut out,
                        limit,
                    )
                }?;
                let control = track && conn.control.storage.has_sendable();
                if control {
                    encode::ready::<{ control::PREFIX }, false, _, C>(
                        &conn.control,
                        controls,
                        capacity.controls,
                        &conn.path,
                        route,
                        &mut out,
                        limit,
                        &mut elicit,
                    )?;
                }
                if track {
                    selected = unsafe {
                        conn.handshake.crypto.write::<false, _>(
                            conn::Epoch::Application,
                            limit.saturating_sub(out.len()),
                            &mut out,
                        )
                    }?;
                }
                elicit |= selected.is_some();
                if control
                    && !encode::ready::<{ control::PATH_RESPONSE }, true, _, C>(
                        &conn.control,
                        controls,
                        capacity.controls,
                        &conn.path,
                        route,
                        &mut out,
                        limit,
                        &mut elicit,
                    )?
                    && !encode::ready::<{ control::PATH_CHALLENGE }, true, _, C>(
                        &conn.control,
                        controls,
                        capacity.controls,
                        &conn.path,
                        route,
                        &mut out,
                        limit,
                        &mut elicit,
                    )?
                {
                    encode::ready::<{ control::SUFFIX }, false, _, C>(
                        &conn.control,
                        controls,
                        capacity.controls,
                        &conn.path,
                        route,
                        &mut out,
                        limit,
                        &mut elicit,
                    )?;
                }
                let mut left = conn::RECOVERY_STREAM_LIMIT;
                let mut work = RetryWork::new(&mut left);
                while track
                    && streams.len() < usize::from(capacity.streams.get())
                    && let Some(vacant) = streams.vacancy()
                {
                    let next = unsafe {
                        log::retry(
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
                    done = controls
                        .as_slice()
                        .iter()
                        .any(|record| record.kind() == frame::TYPE_HANDSHAKE_DONE);
                    let extras = usize::from(ack.is_included())
                        + usize::from(selected.is_some())
                        + usize::from(done && conn.path.origin.issued().is_some());
                    fresh = unsafe {
                        conn.streams.state.transmit.write::<false, _, C>(
                            &mut conn.control,
                            &conn.path,
                            false,
                            controls,
                            streams.len(),
                            extras,
                            &mut conn.scratch.frames,
                            capacity,
                            &mut out,
                            limit,
                            &mut elicit,
                        )
                    }?;
                }
            }
            if out.len() == body {
                return Ok(None);
            }
        }
    }
    if O::PAD && !PTO && !DATAGRAM && !CLOSE && probe.is_none() && elicit && out.len() < limit {
        let needed = limit - out.len();
        unsafe { out.fill_exact(needed, frame::TYPE_PADDING) }?;
    }
    if controls.as_slice().iter().any(|record| {
        matches!(
            record.kind(),
            frame::TYPE_PATH_CHALLENGE | frame::TYPE_PATH_RESPONSE
        )
    }) {
        let padded = builder::short_for(pmtud::BASE_PMTU as usize, body - start, width);
        if route.path().is_none()
            && limit - body < padded
            && permit::limit(
                &conn.egress.activity,
                conn.path.address.overhead(),
                pmtud::BASE_PMTU as usize,
            )
            .is_some_and(|limit| limit >= pmtud::BASE_PMTU as usize)
        {
            return Ok(None);
        }
        let end = body + padded.min(limit - body);
        if out.len() < end {
            let needed = end - out.len();
            unsafe { out.fill_exact(needed, frame::TYPE_PADDING) }?;
        }
    }
    let tracked = !CLOSE
        && (elicit
            || !controls.is_empty()
            || !streams.is_empty()
            || selected.is_some()
            || probe.is_some());
    let admitted = if tracked {
        Some(Record::reserve(
            &mut conn.streams.state.transmit,
            &mut conn.egress.recovery.packet_journals,
            conn::Epoch::Application,
            number.protected(),
            controls,
            streams,
            conn.scratch.frames.as_chunks::<4>().0,
            fresh,
        )?)
    } else {
        None
    };
    let prepared = records::prepare(selected)?;
    let padding = if CLOSE {
        0
    } else {
        Payload::padding(out.len() - body, width)
    };
    let end = out.len() + padding;
    let bytes = NonZero::<usize>::MIN.saturating_add(end - start + conn::TAG_LEN - 1);
    let amp = target.admit(&conn.egress.activity, bytes)?;
    let pn = number.protected();
    let number = match conn::Epoch::Application
        .bind_mut(&mut conn.egress.recovery.spaces)
        .bind(number)
    {
        Ok(number) => number,
        Err(_) => return Ok(None),
    };
    let Some(key) = conn.handshake.keys.write() else {
        drop(number.release());
        return Ok(None);
    };
    let key = key.permit().map_err(Admission::Protection)?;
    let number = number.begin();
    if padding != 0 {
        unsafe { out.fill_exact(padding, frame::TYPE_PADDING) }?;
    }
    // SAFETY: the unchanged layout and initialized header/body belong to this root loan.
    let tag = unsafe { crypto::raw::seal(key.key(), out.as_mut_slice(), &layout, start, end) }
        .map_err(Admission::Protection)?;
    let mut out = out.tail(&tag);
    // SAFETY: the same native seal and tag initialize this admitted sample.
    let number =
        unsafe { crypto::raw::mask(key.key(), out.as_mut_slice(), &layout, start, number) }
            .map_err(Admission::Protection)?;
    Commit::commit(out);
    key.finish(&number);
    let crypto = prepared.map(Prepared::commit);
    let tx = Transmission::new(false, elicit, elicit);
    if let Some(record) = admitted {
        // SAFETY: the same owner retains every frozen selection and all three admissions.
        unsafe {
            record.commit(
                conn,
                controls,
                streams,
                conn::Epoch::Application,
                pn,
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
    Ok(Some((INSPECT && done, elicit, [0; RANGE])))
}

pub(super) unsafe fn probe<W: encode::Transaction, const S: usize>(
    state: &mut transmit::State<'_>,
    streams: &mut array::Vec<journal::Entry, S>,
    out: &mut W,
    limit: usize,
    mut elicit: bool,
) -> Result<bool, W::ExactError> {
    let mut work = state.deliveries.probe_work();
    while let Some(vacant) = streams.vacancy() {
        let Some(next) = (unsafe { log::probe(state, &mut work, vacant.as_slice(), out, limit) })?
        else {
            break;
        };
        vacant.insert(journal::Entry::Probe(next));
        elicit = true;
    }
    if !elicit {
        if out.as_ref().len() >= limit {
            return Ok(false);
        }
        unsafe { frame::raw::Writer::<false>::write(out, [&[frame::TYPE_PING]]) }?;
    }
    Ok(true)
}
