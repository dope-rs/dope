use crate::conn::output::journals::{self, Transmission};
use crate::conn::output::transmit::packet::{records, seals};
use crate::conn::output::transmit::{Admission, builder, permit, stage};
use crate::conn::wire::{
    packet::{self, Destination},
    path::OutputRoute,
};
use crate::errors::SendFailure;
use crate::proto::recovery::{numbers, pmtud};
use crate::proto::{datagram, path::Peer};
use crate::security::crypto;
use crate::wire::frame;
use crate::wire::packet::{
    LONG_INITIAL, LONG_ZERO_RTT, TAG_LEN,
    header::{self, Payload, widths::Width},
    kind, short,
};
use crate::{conn, stream};
use o3::buffer;
use o3::buffer::write::Sink as _;
use std::{net::SocketAddr, num::NonZero, slice, time};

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
    const TARGETS: usize,
    const P: usize,
    const N: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    sink: &mut O,
    active: &O::Destination,
    targets: &mut [Option<SocketAddr>; TARGETS],
    now: time::Instant,
    maximum: usize,
    (probes, chosen): ([pmtud::Probe; P], [numbers::Packet; N]),
) -> Result<Option<(bool, bool)>, Admission> {
    let (route, cid, maximum, selected) = match chosen.first() {
        Some(number) => conn
            .protocol
            .path
            .output_route(&conn.protocol.control, maximum, number),
        None => (
            OutputRoute::ACTIVE,
            conn.protocol.path.peer.id(),
            maximum.min(usize::from(conn.protocol.path.address.max_payload().get())),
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
        let keys = &conn.protocol.handshake.keys;
        let app = if CLOSE || !LONG { keys.write() } else { None };
        let phase = if let Some(key) = app {
            key.is_key_phase()
        } else {
            if (CLOSE || (LONG && TYPE != LONG_INITIAL && TYPE != LONG_ZERO_RTT))
                && keys.long.handshake().is_some()
            {
                // SAFETY: the selected writer borrows this same reservation and extent.
                break 'packet unsafe {
                    seals::raw::write::<
                        kind::Handshake,
                        CLOSE,
                        PTO,
                        ACK,
                        O,
                        RANGE,
                        DOMAIN,
                        B,
                        TRACKED,
                        C,
                        S,
                    >(conn, &mut reserved, outer, target, now)
                };
            }
            if (CLOSE || (LONG && TYPE == LONG_INITIAL)) && keys.long.initial().is_some() {
                // SAFETY: the selected writer borrows this same reservation and extent.
                break 'packet unsafe {
                    seals::raw::write::<
                        kind::Initial,
                        CLOSE,
                        PTO,
                        ACK,
                        O,
                        RANGE,
                        DOMAIN,
                        B,
                        TRACKED,
                        C,
                        S,
                    >(conn, &mut reserved, outer, target, now)
                };
            }
            if !CLOSE && LONG && TYPE == LONG_ZERO_RTT && keys.long.early().is_some() {
                // SAFETY: the selected writer borrows this same reservation and extent.
                break 'packet unsafe {
                    seals::raw::write::<
                        kind::ZeroRtt,
                        CLOSE,
                        PTO,
                        ACK,
                        O,
                        RANGE,
                        DOMAIN,
                        B,
                        TRACKED,
                        C,
                        S,
                    >(conn, &mut reserved, outer, target, now)
                };
            }
            break 'packet Ok(None);
        };
        // SAFETY: key selection succeeded after the original native reservation.
        let out = unsafe { O::out(&mut reserved, outer) };
        let close = if CLOSE {
            let Some(close) = conn.protocol.egress.lifecycle.close() else {
                break 'packet Ok(None);
            };
            Some(close)
        } else {
            None
        };
        let probe = probes.first().copied();
        if let Some(probe) = probe
            && (!permit::can_track(&conn.protocol.egress)
                || probe.get() > out.remaining() - target.overhead())
        {
            break 'packet Ok(None);
        }
        let number = match chosen.into_iter().next() {
            Some(number) => number,
            None => {
                let Some(number) = conn::Epoch::Application
                    .bind(&conn.protocol.egress.recovery.spaces)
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
        let head = buffer::raw::Initializer::len(&header);
        let closing = if let Some(close) = close {
            let Some(limit) = (out.remaining() - start)
                .checked_sub(head + conn::TAG_LEN)
                .and_then(NonZero::new)
            else {
                break 'packet Ok(None);
            };
            let Some(close) = builder::Close::admit(close, conn::Epoch::Application, limit) else {
                break 'packet Ok(None);
            };
            Some(close)
        } else {
            None
        };
        if let Some(probe) = probe
            && probe.get() < head + conn::TAG_LEN + 1
        {
            break 'packet Ok(None);
        }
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
        conn.scratch.frames.clear();
        if let Some(close) = closing {
            // SAFETY: this native packet retains the close's admitted extent.
            if let Err(error) = unsafe { builder::raw::close(close, &mut out) } {
                break 'packet Err(error);
            }
        }
        // SAFETY: this reservation owns the initialized header and its admitted body and tag.
        unsafe {
            super::raw::seal::<CLOSE, PTO, ACK, DATAGRAM, N, C, S, O, DOMAIN, B, TRACKED, RANGE, P>(
                conn,
                now,
                header::Prefix::new(out, layout, start),
                target,
                (number, width),
                route,
                probes,
            )
        }
    };
    let rejected = match result {
        Ok(Some((done, flight, range))) => {
            // SAFETY: the same writer completed native protection and packet publication.
            unsafe { O::publish(reserved, target, range) };
            if let Some(entry) = targets.first_mut() {
                *entry = target.address();
            }
            return Ok(Some((done, flight)));
        }
        Ok(None) => Ok(None),
        Err(error) => Err(error),
    };
    O::recycle(reserved);
    rejected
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
    if conn.protocol.egress.lifecycle.state.is_closing() {
        return Err(SendFailure::Closed(packet));
    }
    let Some(limit) = conn.view().payload_max() else {
        return Err(SendFailure::Unsupported(packet));
    };
    if packet.len() > limit {
        return Err(SendFailure::TooLarge(packet));
    }
    let pto = match stage::prepare(conn, now) {
        Ok(pto) if !conn.protocol.egress.lifecycle.state.is_closing() => pto,
        Ok(_) => {
            return Err(SendFailure::Closed(packet));
        }
        Err(error) => return Err(SendFailure::Admission(packet, error)),
    };
    let Some(max) = NonZero::new(max) else {
        return Err(SendFailure::Full(packet));
    };
    let (key, number, max) = if let Some(key) = conn.protocol.handshake.keys.write()
        && let Some(permit::Pooled::Ready { number, limit }) = permit::pooled(conn, now, max)
    {
        (key, number, limit)
    } else {
        conn.streams.events.arm_retry();
        return Err(SendFailure::Full(packet));
    };
    let max = max.get();
    let limit = max
        .saturating_sub(conn::TAG_LEN)
        .saturating_sub(1)
        .saturating_sub(packet.len());

    let outer = target.prefix();
    let prefix = &mut conn.scratch.frames;
    let dcid = conn.protocol.path.peer.id();
    let needed = outer.len() + 1 + dcid.len() + usize::from(number.encoded_len());
    let mut encoded = match short::Ref::new(dcid.as_ref_id(), number.encoding(), key.is_key_phase())
        .prefix(prefix, outer)
    {
        Ok(encoded) => encoded,
        Err(error) => {
            prefix.clear();
            return Err(SendFailure::Admission(
                packet,
                Admission::Payload {
                    error,
                    requested: needed,
                },
            ));
        }
    };
    // SAFETY: this reference preserves Prefix's original checked writes.
    let ack = match unsafe {
        builder::raw::ack::<kind::OneRtt, false, _>(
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
            Admission::Datagram(datagram::Error::Maximum {
                bytes,
                maximum: max,
            }),
        ));
    }
    let padding = [frame::TYPE_PADDING; header::SAMPLE_END - TAG_LEN - 1];
    if let Err(error) = encoded.write_slices([&padding[..pad_len], &[0x30]]) {
        return Err(SendFailure::Admission(
            packet,
            Admission::Payload {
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
                Admission::Datagram(datagram::Error::Storage(error)),
            ));
        }
    };
    prefix.clear();
    let record = match records::datagram(
        &mut conn.protocol.egress.recovery.packet_journals,
        number.protected(),
    ) {
        Ok(record) => record,
        Err(error) => return Err(SendFailure::Admission(packet, error)),
    };
    let timer =
        match conn
            .protocol
            .egress
            .try_datagram(&conn.protocol.handshake.keys, &conn.peer, now, pto)
        {
            Ok(timer) => timer,
            Err(error) => {
                conn.fail_timing(error);
                return Err(SendFailure::Admission(packet, error.into()));
            }
        };
    let bytes = NonZero::<u16>::MIN.saturating_add((framed.len() - overhead - 1) as u16);
    let amp = match target.admit(&conn.protocol.egress.activity, bytes.into()) {
        Ok(amp) => amp,
        Err(error) => return Err(SendFailure::Admission(packet, error)),
    };
    let number = match conn::Epoch::Application
        .bind_mut(&mut conn.protocol.egress.recovery.spaces)
        .bind(number)
    {
        Ok(number) => number,
        Err(_) => return Err(SendFailure::Full(packet)),
    };
    let key = key.permit().map_err(SendFailure::Crypto)?;
    let end = framed.payload_end();
    framed.join();
    let number = number.begin();
    let wire = packet.lease.as_mut_slice();
    // SAFETY: the same owner retains its admitted header/body/tag extent.
    let tag = unsafe { crypto::raw::seal(key.key(), wire, &layout, overhead, end) }
        .map_err(SendFailure::Crypto)?;
    // SAFETY: the original frame admitted retained TAG_LEN bytes at end.
    unsafe {
        wire.as_mut_ptr()
            .add(end)
            .cast::<[u8; TAG_LEN]>()
            .write(tag);
    }
    // SAFETY: that same key sealed these bytes and the tag initializes the sample.
    let number = unsafe { crypto::raw::mask(key.key(), wire, &layout, overhead, number) }
        .map_err(SendFailure::Crypto)?;
    key.finish(&number);
    let sent = journals::Packet::sealed(number, Transmission::new(false, true, true), bytes, now);
    // SAFETY: the same Machine retains the admitted packet-table slot. This
    // pooled producer has no stream, control or CRYPTO selections.
    unsafe {
        record.commit(
            &mut conn.protocol,
            &mut conn.streams.state,
            &mut records::Frames::<0, 0>::new(&mut conn.scratch.frames),
            &sent,
            None,
        )
    };
    sent.commit::<kind::OneRtt, DOMAIN, B, TRACKED, false, false, false>(
        conn,
        ack,
        OutputRoute::ACTIVE,
        None,
        amp,
    );
    conn.protocol.egress.recovery.timer = timer;
    Ok(datagram::Sealed {
        lease: packet.lease,
    })
}
