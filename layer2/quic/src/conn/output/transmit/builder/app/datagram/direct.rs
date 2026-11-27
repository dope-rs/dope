use crate::conn::output::control::encode::Transaction as _;
use crate::conn::output::transmit::builder::ack;
use o3::buffer::write;
use std::time;

use crate::conn::output::transmit::packet::plan::Body;
use crate::conn::output::transmit::{self, builder};
use crate::proto::recovery::numbers;
use crate::stream;
use crate::wire::frame;
use crate::wire::packet::{header, header::widths, kind};

pub(in crate::conn::output::transmit) unsafe fn write<'d, const DOMAIN: u8, B: stream::Recv>(
    build: &mut builder::Builder<'_, 'd, DOMAIN, B>,
    now: time::Instant,
    frames: &mut write::Spare<'_>,
    limit: usize,
    number: &numbers::Packet,
    commit: &mut Body,
) -> Result<bool, transmit::Admission> {
    let Some(data) = build.egress.datagrams.pending_datagrams.front() else {
        return Ok(false);
    };
    let bytes = data.len() + 1;
    let width = widths::Width::from_pn(number.encoding());
    let bytes = header::Payload::new(bytes, width).get();
    // SAFETY: this same packet retains the admitted body limit.
    let ack = unsafe {
        ack::append::<kind::OneRtt, false, _>(
            &build.receive.packet_numbers,
            now,
            frames,
            limit.saturating_sub(bytes),
        )
    }?;
    let datagram = bytes <= limit.saturating_sub(frames.len());
    if datagram {
        let plain = frames.len() + 1 + data.len();
        let padding = header::Payload::padding(plain, width);
        // SAFETY: the DATAGRAM admission above includes this padding and payload.
        unsafe {
            frames.fill_exact(padding, frame::TYPE_PADDING)?;
            frame::Borrowed::datagram(data).encode_admitted(frames)?;
        }
    }
    if frames.is_empty() {
        return Ok(false);
    }
    commit.flags.ack = ack;
    commit.flags.set_elicit(datagram);
    commit.flags.set_flight(datagram);
    commit.flags.set_datagram(datagram);
    commit.set_queued(datagram);
    Ok(true)
}
