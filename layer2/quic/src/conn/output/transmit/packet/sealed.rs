use crate::conn::output::transmit::packet::seals;
use crate::conn::output::transmit::{Admission, batch::Batch, builder::app::terminal, permit};
use crate::conn::wire::{
    packet::{self, Destination},
    path::OutputRoute,
};
use crate::proto::recovery::{numbers, pmtud};
use crate::wire::packet::{
    LONG_INITIAL, LONG_ZERO_RTT,
    header::{self, Payload, widths::Width},
    kind, short,
};
use crate::{conn, stream};
use o3::buffer;
use std::{num::NonZero, slice};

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
    pub(in crate::conn::output::transmit) fn emit<
        const LONG: bool,
        const TYPE: u8,
        const CLOSE: bool,
        const PTO: bool,
        const ACK: bool,
        const DATAGRAM: bool,
        const P: usize,
        const N: usize,
    >(
        &mut self,
        sink: &mut O,
        maximum: usize,
        probes: [pmtud::Probe; P],
        chosen: [numbers::Packet; N],
    ) -> Result<Option<(bool, bool)>, Admission> {
        let conn = &mut *self.conn;
        let now = self.now;
        let (route, cid, maximum, selected) = match chosen.first() {
            Some(number) => {
                conn.protocol
                    .path
                    .output_route(&conn.protocol.control, maximum, number)
            }
            None => (
                OutputRoute::ACTIVE,
                conn.protocol.path.peer.id(),
                maximum.min(usize::from(conn.protocol.path.address.max_payload().get())),
                None,
            ),
        };
        let target = O::Destination::select(self.active, selected);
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
                let Some((code, fixed)) = terminal::admit(close, conn::Epoch::Application, limit)
                else {
                    break 'packet Ok(None);
                };
                Some((close, limit, code, fixed))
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
                self.seal::<CLOSE, PTO, ACK, DATAGRAM, N, P>(
                    header::Prefix::new(out, layout, start),
                    target,
                    width,
                    number,
                    route,
                    probes,
                )
            }
        };
        match result {
            Ok(Some((done, flight, range))) => {
                // SAFETY: the same writer completed native protection and packet publication.
                unsafe { O::publish(reserved, target, range) };
                if let Some(entry) = self.targets.first_mut() {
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
}
