use crate::conn;
use crate::conn::output::{
    Activity, AmpError, AmpSent,
    control::encode,
    journals::Transmission,
    transmit::{
        self, Admission,
        builder::{ack, app::terminal},
        effects, permit, stage,
    },
};
use crate::conn::stream::state::transmit::log::journal;
use crate::conn::wire::{
    packet::{self, Destination},
    path::OutputRoute,
};
use crate::errors::SendFailure;
use crate::proto::{
    datagram,
    path::Peer,
    recovery::{numbers, pmtud},
};
use crate::{
    security::crypto,
    stream,
    wire::{
        frame,
        packet::{
            LONG_INITIAL, LONG_ZERO_RTT, TAG_LEN,
            header::{self, Payload, widths::Width},
            kind, short,
        },
    },
};
use o3::{
    buffer::{self, write::Sink as _},
    depot::array,
};
use records::Record;
use std::{net::SocketAddr, num::NonZero, slice, time};

mod app;
mod long;
mod records;
pub(in crate::conn::output::transmit) mod seals;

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
    O: packet::raw::Sink<RANGE>,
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
        let keys = &conn.handshake.keys;
        let app = if CLOSE || !LONG { keys.write() } else { None };
        let phase = if let Some(key) = app {
            key.is_key_phase()
        } else {
            if (CLOSE || (LONG && TYPE != LONG_INITIAL && TYPE != LONG_ZERO_RTT))
                && keys.long.handshake().is_some()
            {
                // SAFETY: the original native reservation retains this exact outer extent.
                let out = unsafe { O::out(&mut reserved, outer) };
                break 'packet unsafe {
                    long::write::<
                        kind::Handshake,
                        CLOSE,
                        PTO,
                        ACK,
                        DOMAIN,
                        B,
                        TRACKED,
                        _,
                        C,
                        S,
                        RANGE,
                    >(conn, controls, streams, out, target, now)
                };
            }
            if (CLOSE || (LONG && TYPE == LONG_INITIAL)) && keys.long.initial().is_some() {
                // SAFETY: this is the original reservation and admitted outer extent.
                let out = unsafe { O::out(&mut reserved, outer) };
                break 'packet unsafe {
                    long::write::<kind::Initial, CLOSE, PTO, ACK, DOMAIN, B, TRACKED, _, C, S, RANGE>(
                        conn, controls, streams, out, target, now,
                    )
                };
            }
            if !CLOSE && LONG && TYPE == LONG_ZERO_RTT && keys.long.early().is_some() {
                // SAFETY: this is the original reservation and admitted outer extent.
                let out = unsafe { O::out(&mut reserved, outer) };
                break 'packet unsafe {
                    long::write::<kind::ZeroRtt, CLOSE, PTO, ACK, DOMAIN, B, TRACKED, _, C, S, RANGE>(
                        conn, controls, streams, out, target, now,
                    )
                };
            }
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
        let head = buffer::raw::Initializer::len(&header);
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
        conn.scratch.frames.clear();
        if let Some((close, room, code, fixed)) = closing {
            // SAFETY: the original reason truncation stays in this exact body limit.
            if let Err(error) = unsafe {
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
                break 'packet Err(error);
            }
        }
        // SAFETY: this reservation owns the initialized header and its admitted body and tag.
        unsafe {
            app::seal::<CLOSE, PTO, ACK, DATAGRAM, INSPECT, DOMAIN, B, TRACKED, C, S, RANGE, O>(
                conn, out, controls, streams, target, now, layout, width, number, route, probe,
                space, start, body, limit,
            )
        }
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

pub(crate) fn try_pooled<'pool, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    mut packet: datagram::Packet<'pool>,
    now: time::Instant,
    max: usize,
    target: Peer,
) -> Result<datagram::Sealed<'pool>, SendFailure<datagram::Packet<'pool>>> {
    conn.mark(conn::Effects::TRANSMIT);

    let max = max.min(usize::from(target.max_payload().get()));
    if conn.egress.lifecycle.state.is_closing() {
        return Err(SendFailure::Closed(packet));
    }
    let Some(limit) = conn.view().payload_max() else {
        return Err(SendFailure::Unsupported(packet));
    };
    if packet.len() > limit {
        return Err(SendFailure::TooLarge(packet));
    }
    let pto = match stage::prepare(conn, now) {
        Ok(pto) if !conn.egress.lifecycle.state.is_closing() => pto,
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
    let padding = [frame::TYPE_PADDING; header::SAMPLE_END - TAG_LEN - 1];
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
    let record = match Record::datagram(&mut conn.egress.recovery.packet_journals, pn) {
        Ok(record) => record,
        Err(error) => {
            drop(framed);
            return Err(SendFailure::Admission(packet, error));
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
    let tx = Transmission::new(false, true, true);
    // SAFETY: the same Machine retains the admitted packet-table slot. This
    // pooled producer has no stream, control or CRYPTO selections.
    unsafe {
        record.commit::<DOMAIN, B, TRACKED, 0, 0>(
            conn,
            &mut array::Vec::new(),
            &mut array::Vec::new(),
            conn::Epoch::Application,
            pn,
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

pub(crate) fn admit<P>(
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
