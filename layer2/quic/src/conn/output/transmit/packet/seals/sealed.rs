use crate::conn::output::transmit::packet::{records, seals};
use crate::conn::output::{
    journals::{self, Transmission},
    transmit::{
        Admission,
        builder::{self, ack},
        permit::fit,
    },
};
use crate::conn::wire::{
    crypto::tx::stores::table::prepared::Prepared,
    packet::{self, Destination},
    path::OutputRoute,
};
use crate::wire::{
    frame,
    packet::{
        LONG_INITIAL, LONG_ZERO_RTT, QUIC_V1,
        header::{Payload, widths::Width},
        kind, long,
    },
    stream::Initiator,
};
use crate::{conn, proto::recovery::numbers, security::crypto, stream};
use o3::{
    base::Either,
    buffer::{bytes::scope::Publish, write},
};
use std::{num::NonZero, time};

pub(in crate::conn::output::transmit::packet) fn write<
    const LONG: bool,
    const TYPE: u8,
    const CLOSE: bool,
    const PTO: bool,
    const ACK: bool,
    O: packet::Sink<RANGE>,
    const RANGE: usize,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    const C: usize,
    const S: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    out: (write::raw::Spare<'_, 0, O::Target>, usize),
    target: &O::Destination,
    now: time::Instant,
) -> Result<Option<(bool, bool, [usize; RANGE])>, Admission> {
    let keys = &conn.protocol.handshake.keys.long;
    if (CLOSE || (LONG && TYPE != LONG_INITIAL && TYPE != LONG_ZERO_RTT))
        && keys.handshake().is_some()
    {
        write_kind::<kind::Handshake, CLOSE, PTO, ACK, O, RANGE, _, _, _, C, S>(
            conn, out, target, now,
        )
    } else if (CLOSE || (LONG && TYPE == LONG_INITIAL)) && keys.initial().is_some() {
        write_kind::<kind::Initial, CLOSE, PTO, ACK, O, RANGE, _, _, _, C, S>(
            conn, out, target, now,
        )
    } else if !CLOSE && LONG && TYPE == LONG_ZERO_RTT && keys.early().is_some() {
        write_kind::<kind::ZeroRtt, CLOSE, PTO, ACK, O, RANGE, _, _, _, C, S>(
            conn, out, target, now,
        )
    } else {
        Ok(None)
    }
}

fn write_kind<
    K: seals::LongKind,
    const CLOSE: bool,
    const PTO: bool,
    const ACK: bool,
    O: packet::Sink<RANGE>,
    const RANGE: usize,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    const C: usize,
    const S: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    (out, room): (write::raw::Spare<'_, 0, O::Target>, usize),
    target: &O::Destination,
    now: time::Instant,
) -> Result<Option<(bool, bool, [usize; RANGE])>, Admission> {
    let close = if CLOSE {
        let Some(close) = conn.protocol.egress.lifecycle.close() else {
            return Ok(None);
        };
        Some(close)
    } else {
        None
    };
    let Some((number, limit, elicits)) = fit::crypto::<K, PTO, DOMAIN, B, TRACKED>(conn, room)
    else {
        return Ok(None);
    };
    if PTO && (!elicits || ACK) {
        return Ok(None);
    }
    let close = if let Some(close) = close {
        let Some(close) = builder::Close::admit(close, K::EPOCH, limit) else {
            return Ok(None);
        };
        Some(close)
    } else {
        None
    };
    let limit = limit.get();
    let prefix = target.prefix();
    let start = prefix.len();
    let fields = long::Fields {
        version: QUIC_V1,
        dcid: conn.protocol.path.peer.id().as_ref_id(),
        scid: conn.protocol.path.local.cid(),
        token: if K::TYPE == LONG_INITIAL {
            Some(conn.protocol.path.origin.initial())
        } else {
            None
        },
        packet_number: number.encoding(),
    };
    let body = start + fields.header_len::<K>(limit as u16);
    let Ok(mut out) = out.try_tail::<{ conn::TAG_LEN }>(0) else {
        return Ok(None);
    };
    let mut writer = out.slice();
    let Ok(stage) = writer.try_stage(body + limit) else {
        return Ok(None);
    };
    let Ok(mut staged) = stage.try_split(body) else {
        unreachable!("header")
    };
    let mut packet = records::Frames::<C, S>::new(&mut conn.scratch.frames);
    let mut ack = numbers::AckCommit::NONE;
    let mut selected = None;
    let mut fresh = 0;
    let mut elicit = false;
    let flight;
    let plain = {
        let mut frames = staged.body();
        if let Some(close) = close {
            close.write(&mut frames);
            if K::TYPE == LONG_INITIAL
                && matches!(conn.peer.local, Initiator::Client)
                && frames.as_ref().len() < limit
            {
                let pad = limit - frames.as_ref().len();
                frame::Writer::pad(&mut frames, pad);
            }
            flight = false;
        } else if K::TYPE == LONG_ZERO_RTT {
            if PTO {
                if seals::probe(
                    &mut conn.streams.state.transmit,
                    &mut packet.streams,
                    &mut frames,
                    limit,
                    false,
                )
                .is_break()
                {
                    return Ok(None);
                }
            } else {
                fresh = conn.streams.state.transmit.write::<true, _, C, S>(
                    &mut conn.protocol.control,
                    conn.peer.transport_params.is_none(),
                    &mut packet,
                    0,
                    conn.protocol.egress.recovery.packet_journals.pools.budget(),
                    &mut frames,
                )?;
            }
            if frames.as_ref().is_empty() {
                return Ok(None);
            }
            elicit = true;
            flight = true;
        } else {
            let end = if PTO { limit - 1 } else { limit };
            ack = if K::TYPE == LONG_INITIAL {
                ack::write::<kind::Initial, ACK, _>(
                    &conn.receive.packet_numbers,
                    now,
                    &mut frames,
                    end,
                )
            } else {
                ack::write::<kind::Handshake, ACK, _>(
                    &conn.receive.packet_numbers,
                    now,
                    &mut frames,
                    end,
                )
            };
            let room = limit.saturating_sub(frames.as_ref().len());
            if PTO {
                selected =
                    conn.protocol
                        .handshake
                        .crypto
                        .write::<true, _>(K::EPOCH, room, &mut frames);
                if selected.is_none() {
                    frame::Writer::write(&mut frames, [&[frame::TYPE_PING]]);
                }
            } else if !ACK
                && elicits
                && conn.protocol.egress.recovery.packet_journals.can_append(
                    K::EPOCH,
                    number.full(),
                    1,
                )
            {
                selected =
                    conn.protocol
                        .handshake
                        .crypto
                        .write::<false, _>(K::EPOCH, room, &mut frames);
            }
            if !PTO && frames.as_ref().is_empty() {
                return Ok(None);
            }
            elicit = PTO || selected.is_some();
            let padded = K::TYPE == LONG_INITIAL
                && (matches!(conn.peer.local, Initiator::Client) || elicit)
                && frames.as_ref().len() < limit;
            if padded {
                let needed = limit - frames.as_ref().len();
                frame::Writer::pad(&mut frames, needed);
            }
            flight = elicit || padded;
        }
        frames.len()
    };
    let tracked = !CLOSE
        && (flight
            || K::TYPE == LONG_ZERO_RTT
            || !packet.controls.is_empty()
            || !packet.streams.is_empty()
            || selected.is_some());
    let admitted = if tracked {
        Some(packet.reserve::<K>(
            &mut conn.streams.state.transmit,
            Either::Right(&mut conn.protocol.egress.recovery.packet_journals),
            number.protected(),
            fresh,
        )?)
    } else {
        None
    };
    let prepared = records::prepare(selected)?;
    let width = Width::from_pn(number.encoding());
    let padding = Payload::padding(plain, width);
    let payload = plain + padding;
    let (layout, offset) = fields.write::<K, RANGE>(&mut staged.head(), prefix, payload as u16);
    let head = layout.pn_offset().get() + width.get();
    let at = start + offset;
    let bytes = NonZero::<u16>::MIN.saturating_add((head + payload + conn::TAG_LEN - 1) as u16);
    let amp = target.admit(&conn.protocol.egress.activity, bytes.into())?;
    let number = match K::EPOCH
        .bind_mut(&mut conn.protocol.egress.recovery.spaces)
        .bind(number)
    {
        Ok(number) => number,
        Err(_) => return Ok(None),
    };
    let Some(key) = K::write_key(&conn.protocol.handshake.keys) else {
        drop(number.release());
        return Ok(None);
    };
    let key = key.permit().map_err(Admission::Protection)?;
    let number = number.begin();
    if RANGE == 0 {
        write::raw::Stage::compact(staged);
    } else if staged.try_commit().is_err() {
        unreachable!("header")
    }
    if padding != 0 {
        frame::Writer::pad(&mut out, padding);
    }
    let draft = crypto::draft(out, at, layout.pn_offset(), bytes).map_err(Admission::Protection)?;
    let (out, number) = key.protect(draft, number).map_err(Admission::Protection)?;
    Publish::publish(out);
    let crypto = prepared.map(Prepared::commit);
    let sent = journals::Sent::sealed(
        number,
        Transmission::new(K::TYPE == LONG_ZERO_RTT, elicit, flight),
        bytes,
        now,
    );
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
    sent.commit::<K, DOMAIN, B, TRACKED, CLOSE, PTO, false>(
        conn,
        ack,
        OutputRoute::ACTIVE,
        None,
        amp,
    );
    if !CLOSE
        && K::EPOCH == conn::Epoch::Handshake
        && !conn.protocol.egress.lifecycle.state.is_closing()
        && matches!(conn.peer.local, Initiator::Client)
        && conn.protocol.handshake.keys.long.initial().is_some()
    {
        conn.discard(conn::Epoch::Initial);
        conn.peer.reconcile.insert(conn::Effects::RECOVERY);
    }
    Ok(Some((false, flight, [offset; RANGE])))
}
