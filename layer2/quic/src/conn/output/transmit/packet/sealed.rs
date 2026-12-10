use crate::conn::output::journals::{self, Transmission};
use crate::conn::output::transmit::packet::records;
use crate::conn::output::transmit::{Admission, builder, permit, stage};
use crate::conn::wire::{packet::Destination, path::OutputRoute};
use crate::errors::SendFailure;
use crate::proto::{datagram, path::Peer};
use crate::security::crypto;
use crate::wire::frame;
use crate::wire::packet::{
    TAG_LEN,
    header::{Payload, widths::Width},
    kind, short,
};
use crate::{conn, stream};
use o3::buffer;
use std::{num::NonZero, slice, time};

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
    let len = packet.len();
    if len > limit {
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
    let (key, number, max, entry) = if let Some(key) = conn.protocol.handshake.keys.write()
        && permit::can_pool(conn)
        && let Some(permit::Pooled::Ready {
            number,
            limit,
            entry,
        }) = permit::pooled(&mut conn.protocol.egress, &conn.protocol.path, now, max)
    {
        (key, number, limit, entry)
    } else {
        conn.streams.events.arm_retry();
        return Err(SendFailure::Full(packet));
    };
    let max = max.get();
    let outer = target.prefix();
    let overhead = outer.len();
    let header = short::Ref::new(
        outer,
        conn.protocol.path.peer.id().as_ref_id(),
        number.encoding(),
        key.is_key_phase(),
    );
    let layout = header.layout();
    let width = Width::from_pn(layout.encoding());
    let head = buffer::raw::Initializer::len(&header);
    let inner = head - overhead;
    let mut framing = packet.lease.framing();
    let (ack, ack_len) = builder::raw::pooled_ack(
        &conn.receive.packet_numbers,
        now,
        framing.headroom_mut(),
        head,
        max.saturating_sub(inner + 1 + len + conn::TAG_LEN),
    );
    let padding = Payload::padding(ack_len + 1 + len, width);
    let prefix = head + padding + ack_len + 1;
    let end = prefix + len;
    let bytes = end - overhead + conn::TAG_LEN;
    if bytes > max {
        return Err(SendFailure::Admission(
            packet,
            Admission::Datagram(datagram::Error::Maximum {
                bytes,
                maximum: max,
            }),
        ));
    }
    let framed = match framing.try_reserve(prefix, conn::TAG_LEN) {
        Ok(framed) => framed,
        Err(error) => {
            return Err(SendFailure::Admission(
                packet,
                Admission::Datagram(datagram::Error::Storage(error)),
            ));
        }
    };
    let record = match records::packet(entry, number.protected()) {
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
    let bytes = NonZero::<u16>::MIN.saturating_add((bytes - 1) as u16);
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
    let number = number.begin();
    let wire = framed.join();
    // SAFETY: the frame admitted the header, padding, ACK and final DATAGRAM type before payload.
    unsafe {
        let base = wire.as_mut_ptr();
        buffer::raw::Initializer::initialize(header, slice::from_raw_parts_mut(base.cast(), head));
        base.add(head).write_bytes(frame::TYPE_PADDING, padding);
        base.add(prefix - 1).write(frame::TYPE_DATAGRAM);
    }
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
            (0, 0),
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
