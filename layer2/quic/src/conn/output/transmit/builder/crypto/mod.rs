use crate::conn::output::transmit::{self, builder, builder::ack, packet::plan::Body};
use crate::conn::wire::crypto::tx;
use crate::proto::recovery::numbers;
use crate::stream;
use crate::wire::{
    frame,
    packet::{self, kind},
    stream::Initiator,
};
use o3::buffer::write;
use std::time;
use write::Sink as _;

mod room;
pub(in crate::conn) use room::Room;

pub(in crate::conn::output::transmit) fn write<
    'd,
    'tx,
    K: kind::Long + numbers::AckSpace,
    const PTO_PROBE: bool,
    const ACK_ONLY: bool,
    const DOMAIN: u8,
    B: stream::Recv,
>(
    build: &mut builder::Builder<'_, 'd, DOMAIN, B>,
    tx: &'tx mut tx::Tx,
    selected: &mut Option<tx::Selection<'tx>>,
    now: time::Instant,
    mut frames: &mut write::Append<'_>,
    limit: usize,
    elicits: bool,
    number: &numbers::Packet,
    commit: &mut Body,
) -> Result<bool, transmit::Admission> {
    if PTO_PROBE && (!elicits || ACK_ONLY) {
        return Ok(false);
    }
    let epoch = K::EPOCH;
    let pn = number.full();
    let ack = unsafe {
        ack::append::<K, ACK_ONLY, _>(
            &build.receive.packet_numbers,
            now,
            &mut frames,
            if PTO_PROBE { limit - 1 } else { limit },
        )
    }?;
    let room = limit.saturating_sub(frames.len());
    if PTO_PROBE {
        *selected = unsafe { tx.write::<true, _>(epoch, room, &mut frames) }?;
        if selected.is_none() {
            frames
                .write_byte(frame::TYPE_PING)
                .map_err(|error| transmit::Admission::Payload {
                    error,
                    requested: 1,
                })?;
        }
    } else if !ACK_ONLY
        && elicits
        && build
            .egress
            .recovery
            .packet_journals
            .space(epoch)
            .has_room_for(pn, 2)
    {
        *selected = unsafe { tx.write::<false, _>(epoch, room, &mut frames) }?;
    }
    if !PTO_PROBE && frames.is_empty() {
        return Ok(false);
    }
    let elicit = PTO_PROBE || selected.is_some();
    let padded = K::TYPE == packet::LONG_INITIAL
        && (matches!(build.peer.local, Initiator::Client) || elicit)
        && frames.len() < limit;
    if padded {
        let needed = limit - frames.len();
        frames
            .try_fill(needed, frame::TYPE_PADDING)
            .map_err(|error| transmit::Admission::Payload {
                error,
                requested: needed,
            })?;
    }
    commit.flags.set_elicit(elicit);
    commit.flags.set_flight(elicit || padded);
    commit.flags.ack = ack;
    commit.flags.set_probe(PTO_PROBE);
    Ok(true)
}
