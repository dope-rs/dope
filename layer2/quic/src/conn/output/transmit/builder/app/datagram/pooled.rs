use crate::conn::life::datagram::Datagrams;
use crate::conn::output::recovery::timer;
use crate::conn::output::transmit::builder::ack;
use std::{num::NonZero, time};

use crate::conn::output::journals;
use crate::conn::output::transmit::packet::plan::Body;
use crate::conn::output::transmit::{
    self, Destination, Emission, builder, effects, packet, permit, stage,
};
use crate::errors::SendFailure;
use crate::proto::datagram;
use crate::stream;
use crate::wire::{
    frame,
    packet::{self as wire_packet, header, kind, short},
};
use crate::{conn, security::crypto};
use o3::buffer::write::Sink as _;

impl<'a, 'd, const DOMAIN: u8, B: stream::Recv, const RECONCILE: bool>
    Emission<'a, 'd, DOMAIN, B, RECONCILE>
{
    pub(in crate::conn::output::transmit) fn try_packet_with<'pool>(
        &mut self,
        mut packet: datagram::Packet<'pool>,
        now: time::Instant,
        max: usize,
        destination: Destination,
    ) -> Result<datagram::Sealed<'pool>, SendFailure<datagram::Packet<'pool>>> {
        let conn = &mut *self.connection;
        if conn.is_closing() {
            return Err(SendFailure::Closed(packet));
        }
        let Some(limit) = Datagrams::<DOMAIN, B, false>::new(conn).max_payload() else {
            return Err(SendFailure::Unsupported(packet));
        };
        if packet.len() > limit {
            return Err(SendFailure::TooLarge(packet));
        }
        let pto = match stage::Stage::new(conn).try_one_rtt(now) {
            Ok(stage::Outcome::Ready(pto)) if !conn.is_closing() => pto,
            Ok(stage::Outcome::Ready(_) | stage::Outcome::Closed) => {
                return Err(SendFailure::Closed(packet));
            }
            Err(error) => return Err(SendFailure::Admission(packet, error)),
        };
        let Some(max) = NonZero::new(max) else {
            return Err(SendFailure::Full(packet));
        };
        let Some(permit::Pooled::Ready(admitted)) = permit::Permit::new(conn).pooled(now, max)
        else {
            if RECONCILE {
                conn.streams.events.arm_retry();
            }
            return Err(SendFailure::Full(packet));
        };
        let (phase, number, max) = admitted.into_parts();
        let mut records = builder::Records::new();
        let max = max.get();
        let limit = max
            .saturating_sub(conn::TAG_LEN)
            .saturating_sub(1)
            .saturating_sub(packet.len());

        let peer = destination.network();
        let outer = peer
            .as_ref()
            .and_then(|peer| peer.ticket())
            .map_or(&[][..], |ticket| &ticket.as_bytes()[..]);
        let prefix = &mut conn.scratch.frames;
        let dcid = *conn.path.peer.id();
        let needed = outer.len() + 1 + dcid.len() + usize::from(number.encoded_len());
        let mut encoded = match short::Ref::new(dcid.as_ref_id(), number.encoding(), phase)
            .prefix(prefix, outer)
        {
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
        let width = header::widths::Width::from_pn(layout.encoding());
        let head = layout.pn_offset() + width.get();
        let plain = encoded.as_ref().len() - head + 1 + packet.len();
        let pad_len = header::Payload::padding(plain, width);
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
        let padding = [frame::TYPE_PADDING; header::SAMPLE_END - wire_packet::TAG_LEN - 1];
        if let Err(error) = encoded.write_slices([&padding[..pad_len], &[0x30]]) {
            return Err(SendFailure::Admission(
                packet,
                transmit::Admission::Payload {
                    error,
                    requested: encoded.storage_len() + pad_len + 1,
                },
            ));
        }
        let (prefix_bytes, layout, overhead) = encoded.into_parts();
        let framed = match packet.lease.try_frame(prefix_bytes, conn::TAG_LEN) {
            Ok(framed) => framed,
            Err(error) => {
                return Err(SendFailure::Admission(
                    packet,
                    transmit::Admission::Datagram(datagram::Error::Storage(error)),
                ));
            }
        };
        prefix.clear();
        let mut commit = Body::new(conn::Epoch::Application);
        commit.flags.ack = ack;
        commit.flags.set_elicit(true);
        commit.flags.set_flight(true);
        commit.flags.set_datagram(true);
        let reserved = match records.track(
            &mut conn.egress.recovery.packet_journals,
            &mut conn.streams.state,
            &mut conn.control,
            &mut conn.path.local,
            &number,
            &commit,
        ) {
            Ok(reserved) => reserved,
            Err(error) => {
                drop(framed);
                return Err(SendFailure::Admission(packet, error));
            }
        };
        let timer = match timer::Timer::from_parts(
            &conn.egress.activity,
            &conn.egress.lifecycle,
            &conn.egress.recovery.spaces,
            &conn.egress.recovery.rtt,
            &conn.egress.recovery.probe,
            &conn.egress.recovery.timer,
            &conn.egress.recovery.peer_max_ack_delay,
            reserved.table(),
            &conn.handshake.keys,
            conn.peer.local,
            &conn.peer.transport_params,
            conn.peer.local_max_idle_ms,
        )
        .try_datagram(now, pto)
        {
            Ok(timer) => timer,
            Err(error) => {
                drop(framed);
                drop(reserved);
                conn.fail_timing(error);
                return Err(SendFailure::Admission(packet, error.into()));
            }
        };
        let bytes = NonZero::<usize>::MIN.saturating_add(framed.len() - overhead - 1);
        let amp = match packet::admit(&conn.egress.activity, destination, bytes) {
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
        let tag = unsafe { crypto::output::raw::seal(key.key(), wire, &layout, overhead, end) }
            .map_err(SendFailure::Crypto)?;
        // SAFETY: the original frame admission retained TAG_LEN bytes at end.
        unsafe {
            wire.as_mut_ptr()
                .add(end)
                .cast::<[u8; wire_packet::TAG_LEN]>()
                .write(tag);
        }
        // SAFETY: that same key sealed these bytes and the tag initializes the sample.
        let number =
            unsafe { crypto::output::raw::mask(key.key(), wire, &layout, overhead, number) }
                .map_err(SendFailure::Crypto)?;
        key.finish(&number);
        commit.bytes = bytes.get();
        reserved.commit(
            journals::Transmission::new(
                commit.flags.is_early(),
                commit.flags.is_eliciting(),
                commit.flags.is_in_flight(),
            ),
            now,
            commit.bytes,
            None,
        );
        effects::commit(
            &mut conn.egress,
            &mut conn.handshake.keys,
            &mut conn.receive.packet_numbers,
            &mut conn.path,
            &conn.control,
            &mut conn.peer.reconcile,
            &mut commit,
            number,
            amp,
            now,
        );
        conn.egress.recovery.timer = timer;
        Ok(datagram::Sealed {
            lease: packet.lease,
        })
    }
}
