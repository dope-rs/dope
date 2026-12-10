use crate::conn::output::transmit::packet::{records, seals};
use crate::conn::output::{
    control::encode,
    journals::{self, Transmission},
    transmit::{Admission, builder, permit::fit},
};
use crate::conn::stream::state::transmit::{
    self,
    log::{self, journal},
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
    buffer::write::{self, Commit},
    depot::array,
};
use std::{num::NonZero, ptr, slice, time};

pub(in crate::conn::output::transmit::packet) unsafe fn write<
    const LONG: bool,
    const TYPE: u8,
    const CLOSE: bool,
    const PTO: bool,
    const ACK: bool,
    O: packet::raw::Sink<RANGE>,
    const RANGE: usize,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    const C: usize,
    const S: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    reserved: &mut O::Packet<'_>,
    outer: u32,
    target: &O::Destination,
    now: time::Instant,
) -> Result<Option<(bool, bool, [usize; RANGE])>, Admission> {
    let keys = &conn.protocol.handshake.keys.long;
    if (CLOSE || (LONG && TYPE != LONG_INITIAL && TYPE != LONG_ZERO_RTT))
        && keys.handshake().is_some()
    {
        // SAFETY: the selected writer retains the original reservation and extent.
        unsafe {
            write_kind::<kind::Handshake, CLOSE, PTO, ACK, O, RANGE, _, _, _, C, S>(
                conn, reserved, outer, target, now,
            )
        }
    } else if (CLOSE || (LONG && TYPE == LONG_INITIAL)) && keys.initial().is_some() {
        // SAFETY: the selected writer retains the original reservation and extent.
        unsafe {
            write_kind::<kind::Initial, CLOSE, PTO, ACK, O, RANGE, _, _, _, C, S>(
                conn, reserved, outer, target, now,
            )
        }
    } else if !CLOSE && LONG && TYPE == LONG_ZERO_RTT && keys.early().is_some() {
        // SAFETY: the selected writer retains the original reservation and extent.
        unsafe {
            write_kind::<kind::ZeroRtt, CLOSE, PTO, ACK, O, RANGE, _, _, _, C, S>(
                conn, reserved, outer, target, now,
            )
        }
    } else {
        Ok(None)
    }
}

unsafe fn write_kind<
    K: seals::LongKind,
    const CLOSE: bool,
    const PTO: bool,
    const ACK: bool,
    O: packet::raw::Sink<RANGE>,
    const RANGE: usize,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    const C: usize,
    const S: usize,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    reserved: &mut O::Packet<'_>,
    outer: u32,
    target: &O::Destination,
    now: time::Instant,
) -> Result<Option<(bool, bool, [usize; RANGE])>, Admission> {
    // SAFETY: emit passes the native reservation together with its original extent.
    let mut out = unsafe { O::out(reserved, outer) };
    let close = if CLOSE {
        let Some(close) = conn.protocol.egress.lifecycle.close() else {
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
    let fields = long::raw::Fields {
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
    let head_max = fields.header_len::<K>(limit as u16);
    let body = start + head_max;
    let mut packet = records::Frames::<C, S>::new(&mut conn.scratch.frames);
    let mut ack = numbers::AckCommit::NONE;
    let mut selected = None;
    let mut fresh = 0;
    let mut elicit = false;
    let flight;
    let plain = {
        // SAFETY: the original fit retains this exact L-byte body after the
        // tight maximum header. The uninitialized prefix is not part of Slice.
        let (_, storage) = unsafe { out.spare_parts() };
        let body = unsafe { slice::from_raw_parts_mut(storage.as_mut_ptr().add(body), limit) };
        let mut frames = write::raw::Slice::uninit(body);
        if let Some(close) = close {
            // SAFETY: fit admitted this close in the same packet body.
            unsafe { builder::raw::close(close, &mut frames) }?;
            if K::TYPE == LONG_INITIAL
                && matches!(conn.peer.local, Initiator::Client)
                && frames.as_ref().len() < limit
            {
                let pad = limit - frames.as_ref().len();
                // SAFETY: this packet retains the complete admitted Initial body.
                unsafe { encode::raw::Transaction::pad(&mut frames, pad) };
            }
            flight = false;
        } else if K::TYPE == LONG_ZERO_RTT {
            if PTO {
                if !unsafe {
                    self::probe(
                        &mut conn.streams.state.transmit,
                        &mut packet.streams,
                        &mut frames,
                        limit,
                        false,
                    )
                }? {
                    return Ok(None);
                }
            } else {
                fresh = unsafe {
                    conn.streams.state.transmit.write::<true, _, C, S>(
                        &mut conn.protocol.control,
                        conn.peer.transport_params.is_none(),
                        &mut packet,
                        0,
                        conn.protocol.egress.recovery.packet_journals.pools.budget(),
                        &mut frames,
                    )
                }?;
            }
            if frames.as_ref().is_empty() {
                return Ok(None);
            }
            elicit = true;
            flight = true;
        } else {
            let end = if PTO { limit - 1 } else { limit };
            ack = if K::TYPE == LONG_INITIAL {
                unsafe {
                    builder::raw::ack::<kind::Initial, ACK, _>(
                        &conn.receive.packet_numbers,
                        now,
                        &mut frames,
                        end,
                    )
                }?
            } else {
                unsafe {
                    builder::raw::ack::<kind::Handshake, ACK, _>(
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
                    conn.protocol
                        .handshake
                        .crypto
                        .write::<true, _>(K::EPOCH, room, &mut frames)
                }?;
                if selected.is_none() {
                    unsafe {
                        frame::raw::Writer::<false>::write(&mut frames, [&[frame::TYPE_PING]])
                    }?;
                }
            } else if !ACK
                && elicits
                && conn.protocol.egress.recovery.packet_journals.can_append(
                    K::EPOCH,
                    number.full(),
                    1,
                )
            {
                selected = unsafe {
                    conn.protocol
                        .handshake
                        .crypto
                        .write::<false, _>(K::EPOCH, room, &mut frames)
                }?;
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
                unsafe { encode::raw::Transaction::pad(&mut frames, needed) };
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
    let tag = unsafe { crypto::raw::seal(key, out.as_mut_slice(), &layout, at, end) }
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
    let number = unsafe { crypto::raw::mask(key, out.as_mut_slice(), &layout, at, number) }
        .map_err(Admission::Protection)?;
    Commit::commit(out);
    let crypto = prepared.map(Prepared::commit);
    let sent = journals::Packet::sealed(
        number,
        Transmission::new(K::TYPE == LONG_ZERO_RTT, elicit, flight),
        bytes,
        now,
    );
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

pub(in crate::conn::output::transmit::packet) unsafe fn probe<
    W: encode::raw::Transaction,
    const S: usize,
>(
    state: &mut transmit::State<'_>,
    streams: &mut array::Vec<journal::Entry, S>,
    out: &mut W,
    limit: usize,
    mut elicit: bool,
) -> Result<bool, W::ExactError> {
    let mut work = state.deliveries.probe_work();
    while let Some(vacant) = streams.vacancy() {
        let Some(next) =
            (unsafe { log::raw::Scan::probe(state, &mut work, vacant.as_slice(), out, limit) })?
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
