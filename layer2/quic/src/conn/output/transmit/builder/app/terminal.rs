use crate::conn::output::control::encode::Transaction;
use crate::conn::output::transmit::builder::ack;
use o3::buffer::{raw::Initializer as _, write};
use std::{num::NonZero, time};
use write::SpareExt as _;

use crate::conn::output::transmit::{
    self, builder,
    packet::{self, plan::Body, seals},
    permit::{self, fit},
};
use crate::conn::wire::permits;
use crate::conn::{self, life::status::phase};
use crate::proto::recovery::pmtud;
use crate::security::crypto;
use crate::wire::frame::close;
use crate::{
    stream,
    wire::{
        frame,
        packet::{self as wire_packet, header, kind, long, short},
        stream::Initiator,
        varint,
    },
};

pub(in crate::conn::output::transmit) unsafe fn write_probe<
    'd,
    const DOMAIN: u8,
    B: stream::Recv,
>(
    build: &mut builder::Builder<'_, 'd, DOMAIN, B>,
    now: time::Instant,
    frames: &mut write::Spare<'_>,
    space: usize,
    probe: pmtud::Probe,
    commit: &mut Body,
) -> Result<(), transmit::Admission> {
    // SAFETY: the same pre-header probe fit retained space plus one PING byte.
    let ack = unsafe {
        ack::append::<kind::OneRtt, false, _>(&build.receive.packet_numbers, now, frames, space)
    }?;
    let padding = space - frames.len();
    // SAFETY: ACK used at most space; PING and padding complete space + 1.
    unsafe {
        frame::raw::Writer::<false>::write(frames, [&[frame::TYPE_PING]])?;
        frames.fill_exact(padding, frame::TYPE_PADDING)?;
    }
    commit.flags.ack = ack;
    commit.flags.set_elicit(true);
    commit.flags.set_flight(true);
    commit.path.pmtud_probe = Some(probe);
    Ok(())
}

pub(in crate::conn::output::transmit) fn admit(
    close: &phase::Close,
    epoch: conn::Epoch,
    limit: NonZero<usize>,
) -> Option<(close::Code, usize)> {
    let code = match close {
        phase::Close::LocalApplication { error_code, .. } if epoch == conn::Epoch::Application => {
            close::Code::Application(*error_code)
        }
        phase::Close::LocalApplication { .. } => close::Code::Transport {
            error_code: conn::APPLICATION_ERROR,
            frame_type: varint::VarInt::ZERO,
        },
        phase::Close::LocalTransport(value) => close::Code::Transport {
            error_code: *value,
            frame_type: varint::VarInt::ZERO,
        },
        phase::Close::PeerApplication { .. } | phase::Close::PeerTransport { .. } => return None,
    };
    let fixed = 1 + usize::from(match code {
        close::Code::Application(value) => value.as_varint().encoded_len(),
        close::Code::Transport {
            error_code,
            frame_type,
        } => error_code.encoded_len() + frame_type.encoded_len(),
    });
    (fixed < limit.get()).then_some((code, fixed))
}

pub(in crate::conn::output::transmit) unsafe fn write_close<W: Transaction>(
    close: &phase::Close,
    local: Initiator,
    frames: &mut W,
    limit: NonZero<usize>,
    fixed: usize,
    code: close::Code,
    commit: &mut Body,
) -> Result<(), transmit::Admission> {
    let epoch = commit.epoch;
    let limit = limit.get();
    let mut reason: &[u8] = match close {
        phase::Close::LocalApplication { reason, .. } if epoch == conn::Epoch::Application => {
            reason
        }
        _ => &[],
    };
    while fixed + varint::VarInt::width(reason.len()) + reason.len() > limit {
        let len = reason.len();
        let encoded = fixed + varint::VarInt::width(len) + len;
        reason = &reason[..len.saturating_sub((encoded - limit).max(1))];
    }
    let len = reason.len();
    let close = frame::Borrowed::try_close(code, reason)
        .map_err(|error| transmit::Admission::Encoding { epoch, error })?;
    // SAFETY: the same reason truncation proves every encoded partial sum <= limit.
    unsafe { close.encode_admitted(frames) }.map_err(|error| transmit::Admission::Payload {
        error: error.into(),
        requested: fixed + varint::VarInt::width(len) + len,
    })?;
    if epoch == conn::Epoch::Initial
        && matches!(local, Initiator::Client)
        && frames.as_ref().len() < limit
    {
        let padding = limit - frames.as_ref().len();
        // SAFETY: this exact initialized prefix retains the remainder up to limit.
        unsafe { frames.fill_exact(padding, frame::TYPE_PADDING) }.map_err(|error| {
            transmit::Admission::Payload {
                error: error.into(),
                requested: padding,
            }
        })?;
    }
    commit.flags.set_close(true);
    Ok(())
}

pub(in crate::conn::output::transmit) fn emit_short<
    'd,
    const DOMAIN: u8,
    B: stream::Recv,
    R: permits::Reservation,
    const TARGETS: usize,
    const EFFECTS: usize,
    const TRACKED: usize,
>(
    conn: &mut conn::Machine<'d, DOMAIN, B>,
    destination: transmit::Destination,
    mut permit: R,
    now: time::Instant,
    destinations: &mut [&mut Option<transmit::Destination>; TARGETS],
    effects: &mut [&mut transmit::Effects; EFFECTS],
    sent: &mut [bool; TRACKED],
    phase: bool,
) -> Result<Option<()>, transmit::Admission> {
    let Some(close) = conn.egress.lifecycle.close() else {
        permit.rollback();
        return Ok(None);
    };
    let out = permit.spare();
    let Some(number) = conn::Epoch::Application
        .bind(&conn.egress.recovery.spaces)
        .next()
    else {
        drop(out);
        permit.rollback();
        return Ok(None);
    };
    let header = short::Ref::new(conn.path.peer.id().as_ref_id(), number.encoding(), phase);
    let head = header.encoded_len();
    let Some(limit) = (out.remaining() - destination.overhead())
        .checked_sub(head + conn::TAG_LEN)
        .and_then(NonZero::new)
    else {
        drop(out);
        permit.rollback();
        return Ok(None);
    };
    let Some((code, fixed)) = admit(close, conn::Epoch::Application, limit) else {
        drop(out);
        permit.rollback();
        return Ok(None);
    };
    let prefix = destination.prefix();
    let start = prefix.len();
    let layout = header.layout();
    let width = header::widths::Width::from_pn(layout.encoding());
    let minimum = start + head + header::Payload::new(1, width).get();
    let mut out = match out.try_tail::<{ conn::TAG_LEN }>(minimum) {
        Ok(out) => out,
        Err(out) => {
            drop(out);
            permit.rollback();
            return Ok(None);
        }
    };
    // SAFETY: the original empty suffix admitted prefix, this header, minimum body and tag.
    unsafe {
        let (len, spare) = out.spare_parts();
        let target = spare.as_mut_ptr();
        target
            .cast::<u8>()
            .copy_from_nonoverlapping(prefix.as_ptr(), start);
        header.initialize(target.add(start));
        *len += (start + head) as u32;
    }
    let mut body = Body::new(conn::Epoch::Application);
    let mut frames = out.spare();
    // SAFETY: code/reason trimming remains inside this exact admitted close limit.
    if let Err(error) = unsafe {
        write_close(
            close,
            conn.peer.local,
            &mut frames,
            limit,
            fixed,
            code,
            &mut body,
        )
    } {
        drop(frames);
        drop(out);
        permit.rollback();
        return Err(error);
    }
    frames.commit();
    // A close contains fixed >= 2 bytes plus the reason-length byte, so sample padding is zero.
    let end = out.len();
    let bytes = NonZero::<usize>::MIN.saturating_add(end - start + conn::TAG_LEN - 1);
    let amp = match packet::admit(&conn.egress.activity, destination, bytes) {
        Ok(amp) => amp,
        Err(error) => {
            drop(out);
            permit.rollback();
            return Err(error);
        }
    };
    let number = match conn::Epoch::Application
        .bind_mut(&mut conn.egress.recovery.spaces)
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
    // SAFETY: the same close owns this layout and initialized header/body range.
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
    // SAFETY: native seal and that exact tag initialized the admitted sample.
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
    let observed = if EFFECTS != 0 {
        transmit::Effects::packet(&body, &[], &[], false)
    } else {
        transmit::Effects::EMPTY
    };
    transmit::effects::commit(
        &mut conn.egress,
        &mut conn.handshake.keys,
        &mut conn.receive.packet_numbers,
        &mut conn.path,
        &conn.control,
        &mut conn.peer.reconcile,
        &mut body,
        number,
        amp,
        now,
    );
    transmit::batch::publish::<R, TARGETS, EFFECTS, TRACKED>(
        ready,
        destination,
        observed,
        destinations,
        effects,
        sent,
    );
    Ok(Some(()))
}

pub(in crate::conn::output::transmit) fn emit_long<
    'd,
    const DOMAIN: u8,
    B: stream::Recv,
    R: permits::Reservation,
    const TARGETS: usize,
    const EFFECTS: usize,
    const TRACKED: usize,
    K: seals::LongKind,
>(
    conn: &mut conn::Machine<'d, DOMAIN, B>,
    destination: transmit::Destination,
    mut permit: R,
    now: time::Instant,
    destinations: &mut [&mut Option<transmit::Destination>; TARGETS],
    effects: &mut [&mut transmit::Effects; EFFECTS],
    sent: &mut [bool; TRACKED],
) -> Result<Option<()>, transmit::Admission> {
    let Some(close) = conn.egress.lifecycle.close() else {
        permit.rollback();
        return Ok(None);
    };
    let out = permit.spare();
    let Some((number, limit, _)) = fit::crypto::<K, false, DOMAIN, B>(
        &permit::Permit::new(conn),
        out.remaining() - destination.overhead(),
    ) else {
        drop(out);
        permit.rollback();
        return Ok(None);
    };
    let Some((code, fixed)) = admit(close, K::SPACE, limit) else {
        drop(out);
        permit.rollback();
        return Ok(None);
    };
    let mut body = Body::new(K::SPACE);
    conn.scratch.frames.clear();
    // SAFETY: fit and reason trimming preserve this exact limit; Append retains allocation errors.
    if let Err(error) = unsafe {
        write_close(
            close,
            conn.peer.local,
            &mut write::Append::new(&mut conn.scratch.frames),
            limit,
            fixed,
            code,
            &mut body,
        )
    } {
        drop(out);
        permit.rollback();
        return Err(error);
    }
    conn.scratch.header.clear();
    let failed = {
        let mut out = out;
        'seal: {
            let encoded = match header::Body::<K>::try_new(
                long::Fields {
                    version: wire_packet::QUIC_V1,
                    dcid: conn.path.peer.id().as_ref_id(),
                    scid: conn.path.local.cid(),
                    token: if K::TYPE == wire_packet::LONG_INITIAL {
                        Some(conn.path.origin.initial())
                    } else {
                        None
                    },
                    packet_number: number.encoding(),
                },
                &mut conn.scratch.header,
                &conn.scratch.frames,
            ) {
                Ok(encoded) => encoded,
                Err(error) => {
                    break 'seal Err(transmit::Admission::Header {
                        epoch: K::SPACE,
                        error,
                    });
                }
            };
            let bytes = encoded.wire_len();
            let amp = match packet::admit(&conn.egress.activity, destination, bytes) {
                Ok(amp) => amp,
                Err(error) => break 'seal Err(error),
            };
            let number = match K::SPACE
                .bind_mut(&mut conn.egress.recovery.spaces)
                .bind(number)
            {
                Ok(number) => number,
                Err(_) => break 'seal Ok(None),
            };
            let Some(key) = K::write_key(&conn.handshake.keys) else {
                drop(number.release());
                break 'seal Ok(None);
            };
            let key = match key.permit() {
                Ok(key) => key,
                Err(error) => break 'seal Err(transmit::Admission::Protection(error)),
            };
            let number = number.begin();
            // SAFETY: the original fit retains this source in the exact output suffix.
            let number = match unsafe {
                header::body::raw::seal(key, &mut out, &encoded, destination.prefix(), number)
            } {
                Ok(number) => number,
                Err(error) => break 'seal Err(transmit::Admission::Protection(error)),
            };
            out.commit();
            body.bytes = bytes.get();
            conn.scratch.header.clear();
            conn.scratch.frames.clear();
            let Some(ready) = permit.validate(destination.overhead()) else {
                return Ok(None);
            };
            let observed = if EFFECTS != 0 {
                transmit::Effects::packet(&body, &[], &[], false)
            } else {
                transmit::Effects::EMPTY
            };
            transmit::effects::commit(
                &mut conn.egress,
                &mut conn.handshake.keys,
                &mut conn.receive.packet_numbers,
                &mut conn.path,
                &conn.control,
                &mut conn.peer.reconcile,
                &mut body,
                number,
                amp,
                now,
            );
            transmit::batch::publish::<R, TARGETS, EFFECTS, TRACKED>(
                ready,
                destination,
                observed,
                destinations,
                effects,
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
