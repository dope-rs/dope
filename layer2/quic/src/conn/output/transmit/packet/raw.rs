use crate::conn::output::transmit::packet::{records, seals};
use crate::conn::output::{
    Count,
    control::{
        self,
        encode::{self, Transaction as _},
    },
    journals::{self, Transmission},
    transmit::{
        Admission,
        batch::Batch,
        builder::{self, ack},
        permit,
    },
};
use crate::conn::stream::state::transmit::log::{self, RetryWork, journal};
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
use o3::buffer::write::{self, Commit};
use std::num::NonZero;

impl<
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    O: packet::raw::Sink<RANGE>,
    const RANGE: usize,
    const TARGETS: usize,
    Phase,
    const C: usize,
    const S: usize,
> Batch<'_, '_, DOMAIN, B, TRACKED, O, RANGE, TARGETS, Phase, C, S>
{
    /// The initialized header and all body extents belong to this same reserved packet.
    pub(super) unsafe fn seal<
        const CLOSE: bool,
        const PTO: bool,
        const ACK: bool,
        const DATAGRAM: bool,
        const CHOSEN: usize,
        const P: usize,
    >(
        &mut self,
        prefix: header::Prefix<write::raw::Spare<'_, { conn::TAG_LEN }, O::Target>>,
        target: &O::Destination,
        width: Width,
        number: numbers::Packet,
        route: OutputRoute,
        probes: [pmtud::Probe; P],
    ) -> Result<Option<(bool, bool, [usize; RANGE])>, Admission> {
        let (mut out, layout, start) = prefix.into_parts();
        let conn = &mut *self.conn;
        let mut packet = records::Frames::<C, S>::new(&mut conn.scratch.frames);
        let controls = &mut packet.controls;
        let streams = &mut packet.streams;
        let now = self.now;
        let body = out.len();
        let limit = body + out.remaining();
        let mut ack = numbers::AckCommit::NONE;
        let mut elicit = false;
        let mut selected = None;
        let mut fresh = 0;
        let mut done = false;
        if !CLOSE {
            let track = CHOSEN != 0 && permit::can_track(&conn.protocol.egress);
            let capacity = if track {
                conn.protocol.egress.recovery.packet_journals.pools.budget()
            } else {
                journals::Demand {
                    controls: Count::ZERO,
                    streams: Count::ZERO,
                }
            };
            if CHOSEN != 0 && route.path().is_some() {
                if !encode::ready::<{ control::PATH_RESPONSE }, false, _, C>(
                    &conn.protocol.control,
                    controls,
                    capacity.controls,
                    &conn.protocol.path,
                    route,
                    &mut out,
                    &mut elicit,
                ) {
                    encode::ready::<{ control::PATH_CHALLENGE }, false, _, C>(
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
                        return Ok(None);
                    };
                    Some(data)
                } else {
                    None
                };
                let ack_end = if let Some(probe) = probes.first() {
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
                    ack::append::<kind::OneRtt, ACK, _>(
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
                        out.fill_exact(padding, frame::TYPE_PADDING)?;
                    }
                    elicit = true;
                } else if let Some(data) = datagram {
                    elicit = out.len() <= ack_end;
                    if elicit {
                        let plain = out.len() - body + data.len() + 1;
                        let padding = Payload::padding(plain, width);
                        // SAFETY: the admitted space includes padding and the complete DATAGRAM.
                        unsafe {
                            out.fill_exact(padding, frame::TYPE_PADDING)?;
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
                        return Ok(None);
                    }
                    elicit = true;
                } else if CHOSEN != 0 {
                    let control = track && conn.protocol.control.storage.has_sendable();
                    if control {
                        encode::ready::<{ control::PREFIX }, false, _, C>(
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
                        && !encode::ready::<{ control::PATH_RESPONSE }, true, _, C>(
                            &conn.protocol.control,
                            controls,
                            capacity.controls,
                            &conn.protocol.path,
                            route,
                            &mut out,
                            &mut elicit,
                        )
                        && !encode::ready::<{ control::PATH_CHALLENGE }, true, _, C>(
                            &conn.protocol.control,
                            controls,
                            capacity.controls,
                            &conn.protocol.path,
                            route,
                            &mut out,
                            &mut elicit,
                        )
                    {
                        encode::ready::<{ control::SUFFIX }, false, _, C>(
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
                return Ok(None);
            }
        }
        if O::PAD && !PTO && !DATAGRAM && !CLOSE && P == 0 && elicit && out.len() < limit {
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
                && permit::limit(
                    &conn.protocol.egress.activity,
                    conn.protocol.path.address.overhead(),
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
                || !packet.controls.is_empty()
                || !packet.streams.is_empty()
                || selected.is_some()
                || P != 0);
        let admitted = if tracked {
            Some(packet.reserve::<kind::OneRtt>(
                &mut conn.streams.state.transmit,
                &mut conn.protocol.egress.recovery.packet_journals,
                number.protected(),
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
        let bytes = NonZero::<u16>::MIN.saturating_add((end - start + conn::TAG_LEN - 1) as u16);
        let amp = target.admit(&conn.protocol.egress.activity, bytes.into())?;
        let number = match conn::Epoch::Application
            .bind_mut(&mut conn.protocol.egress.recovery.spaces)
            .bind(number)
        {
            Ok(number) => number,
            Err(_) => return Ok(None),
        };
        let Some(key) = conn.protocol.handshake.keys.write() else {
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
        let sent =
            journals::Sent::sealed(number, Transmission::new(false, elicit, elicit), bytes, now);
        if let Some(record) = admitted {
            // SAFETY: the same owner retains every frozen selection and all three admissions.
            unsafe {
                record.commit(
                    &mut conn.protocol,
                    &mut conn.streams.state,
                    &mut packet,
                    &sent,
                    crypto,
                )
            };
        }
        sent.commit::<kind::OneRtt, DOMAIN, B, TRACKED, CLOSE, PTO, DATAGRAM>(
            conn,
            ack,
            route,
            probes.first().copied(),
            amp,
        );
        Ok(Some((done, elicit, [0; RANGE])))
    }
}
