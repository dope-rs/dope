use crate::conn::output::control::encode::Transaction;
use crate::conn::output::transmit::builder::ack;
use crate::conn::stream::state::transmit::log::journal::Entry;
use o3::buffer::write;
use std::time;

use crate::{
    conn::{
        self,
        output::transmit::{self, builder, packet::plan::Body},
        wire::crypto::tx,
    },
    stream,
    wire::{frame, packet::kind},
};

pub(in crate::conn::output::transmit) unsafe fn one_rtt<
    'd,
    'tx,
    const DOMAIN: u8,
    B: stream::Recv,
>(
    build: &mut builder::Builder<'_, 'd, DOMAIN, B>,
    tx: &'tx mut tx::Tx,
    selected: &mut Option<tx::Selection<'tx>>,
    now: time::Instant,
    frames: &mut write::Spare<'_>,
    limit: usize,
    commit: &mut Body,
) -> Result<bool, transmit::Admission> {
    commit.flags.ack = unsafe {
        ack::append::<kind::OneRtt, false, _>(
            &build.receive.packet_numbers,
            now,
            frames,
            limit.saturating_sub(1),
        )
    }?;
    let room = limit.saturating_sub(frames.len());
    *selected = unsafe { tx.write::<true, _>(conn::Epoch::Application, room, frames) }?;
    if selected.is_some() {
        commit.flags.set_elicit(true);
    }
    build.probe(frames, limit, commit)?;
    unsafe { streams(build, frames, limit, commit) }?;
    unsafe { finish(frames, limit, commit) }
}

pub(in crate::conn::output::transmit) fn early<'d, const DOMAIN: u8, B: stream::Recv>(
    build: &mut builder::Builder<'_, 'd, DOMAIN, B>,
    frames: &mut write::Append<'_>,
    limit: usize,
    commit: &mut Body,
) -> Result<bool, transmit::Admission> {
    let room = limit.saturating_sub(frames.len());
    let mut suffix = frames.append();
    unsafe { streams(build, &mut suffix, room, commit) }?;
    unsafe { finish(&mut suffix, room, commit) }
}

unsafe fn streams<'d, const DOMAIN: u8, B: stream::Recv, W: Transaction>(
    build: &mut builder::Builder<'_, 'd, DOMAIN, B>,
    frames: &mut W,
    limit: usize,
    commit: &mut Body,
) -> Result<(), transmit::Admission> {
    let mut work = build.state.transmit.deliveries.probe_work();
    while let Some(vacant) = build.records.streams.vacancy() {
        let transmit = &mut build.state.transmit;
        // SAFETY: saved node.wire_len is admitted against this same suffix.
        let next = unsafe { transmit.probe(&mut work, vacant.as_slice(), frames, limit) }.map_err(
            |error| transmit::Admission::Payload {
                error: error.into(),
                requested: limit,
            },
        )?;
        let Some(probe) = next else { break };
        vacant.insert(Entry::Probe(probe));
        commit.flags.set_elicit(true);
    }
    Ok(())
}

unsafe fn finish<W: Transaction>(
    frames: &mut W,
    limit: usize,
    commit: &mut Body,
) -> Result<bool, transmit::Admission> {
    if !commit.flags.is_eliciting() {
        if frames.as_ref().len() >= limit {
            return Ok(false);
        }
        // SAFETY: the preceding len < limit admits this PING byte.
        unsafe { frame::raw::Writer::write(frames, [&[frame::TYPE_PING]]) }.map_err(|error| {
            transmit::Admission::Payload {
                error: error.into(),
                requested: 1,
            }
        })?;
    }
    commit.flags.set_elicit(true);
    commit.flags.set_probe(true);
    Ok(true)
}
