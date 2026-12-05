use crate::conn;
use crate::conn::output::{
    Activity, AmpError, AmpSent,
    journals::Transmission,
    transmit::{self, Admission, builder::ack, effects, permit, stage},
};
use crate::conn::wire::{packet::Destination, path::OutputRoute};
use crate::errors::SendFailure;
use crate::proto::{datagram, path::Peer};
use crate::{
    security::crypto,
    stream,
    wire::{
        frame,
        packet::{
            TAG_LEN,
            header::{self, Payload, widths::Width},
            kind, short,
        },
    },
};
use o3::{buffer::write::Sink as _, depot::array};
use records::Record;
use std::{num::NonZero, time};

mod raw;
mod records;
pub(super) mod sealed;
pub(in crate::conn::output::transmit) mod seals;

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
