use crate::conn::output::control::encode::Transaction as _;
use crate::conn::output::transmit::builder::ack;
use crate::conn::stream::state::transmit::log::journal::Entry;
use o3::buffer::write;
use std::time;

use crate::{
    conn::{
        self,
        output::transmit::{self, builder, packet::plan::Body},
        stream::state::transmit::log,
        wire::crypto::tx,
    },
    proto::recovery::{numbers, pmtud},
    stream,
    wire::{frame, packet::kind},
};
use builder::app::probe;

pub(in crate::conn::output::transmit) unsafe fn write<
    'd,
    'tx,
    const PTO_PROBE: bool,
    const ACK_ONLY: bool,
    const DOMAIN: u8,
    B: stream::Recv,
>(
    build: &mut builder::Builder<'_, 'd, DOMAIN, B>,
    tx: &'tx mut tx::Tx,
    selected: &mut Option<tx::Selection<'tx>>,
    now: time::Instant,
    frames: &mut write::Spare<'_>,
    limit: usize,
    number: &numbers::Packet,
    commit: &mut Body,
    pad: bool,
) -> Result<bool, transmit::Admission> {
    let route = commit.path.route;
    let mut select = false;
    if ACK_ONLY {
        if PTO_PROBE {
            return Ok(false);
        }
        commit.flags.ack = unsafe {
            ack::append::<kind::OneRtt, true, _>(&build.receive.packet_numbers, now, frames, limit)
        }?;
    } else if PTO_PROBE {
        if !unsafe { probe::one_rtt(build, tx, selected, now, frames, limit, commit) }? {
            return Ok(false);
        }
    } else {
        let track = build.can_track();
        let other = route.path().is_some();
        if other {
            if let builder::Selection::Empty = builder::put(
                build.control.ready().responses(),
                &mut build.records.controls,
                build.path,
                frames,
                limit,
                commit,
            )? {
                builder::put(
                    build.control.ready().challenges(),
                    &mut build.records.controls,
                    build.path,
                    frames,
                    limit,
                    commit,
                )?;
            }
        } else {
            commit.flags.ack = unsafe {
                ack::append::<kind::OneRtt, false, _>(
                    &build.receive.packet_numbers,
                    now,
                    frames,
                    limit,
                )
            }?;
            let control = track && build.control.ready().has_sendable();
            if control {
                builder::put(
                    build.control.ready().prefix(),
                    &mut build.records.controls,
                    build.path,
                    frames,
                    limit,
                    commit,
                )?;
            }
            let room = limit.saturating_sub(frames.len());
            if track {
                *selected =
                    unsafe { tx.write::<false, _>(conn::Epoch::Application, room, frames) }?;
            }
            if selected.is_some() {
                commit.flags.set_elicit(true);
            }
            if control
                && let builder::Selection::Empty = builder::put(
                    build.control.ready().response(),
                    &mut build.records.controls,
                    build.path,
                    frames,
                    limit,
                    commit,
                )?
                && let builder::Selection::Empty = builder::put(
                    build.control.ready().challenge(),
                    &mut build.records.controls,
                    build.path,
                    frames,
                    limit,
                    commit,
                )?
            {
                builder::put(
                    build.control.ready().suffix(),
                    &mut build.records.controls,
                    build.path,
                    frames,
                    limit,
                    commit,
                )?;
            }
            let mut left = conn::PACKET_STREAM_CAPACITY;
            let mut work = log::RetryWork::new(&mut left);
            while track && let Some(vacant) = build.records.streams.vacancy() {
                let transmit = &mut build.state.transmit;
                // SAFETY: this frame writer retains the same admitted suffix.
                let next = unsafe { transmit.retry(&mut work, vacant.as_slice(), frames, limit) }?;
                let Some(retry) = next else { break };
                vacant.insert(Entry::Retry(retry));
                commit.flags.set_elicit(true);
            }
            select = track;
        }
    }
    if select {
        unsafe { build.write_streams::<false, _>(frames, limit, commit) }?;
    }
    if frames.is_empty() {
        return Ok(false);
    }
    if pad && commit.flags.is_eliciting() && frames.len() < limit {
        let needed = limit - frames.len();
        unsafe { frames.fill_exact(needed, frame::TYPE_PADDING) }?;
    }
    if build.records.controls.as_slice().iter().any(|delivery| {
        matches!(
            delivery.kind(),
            frame::Kind::PathChallenge | frame::Kind::PathResponse
        )
    }) {
        let padded = builder::Builder::<'_, 'd, DOMAIN, B>::short_for(
            &build.path,
            pmtud::BASE_PMTU as usize,
            number.encoding(),
            route,
        );
        if route.path().is_none()
            && limit < padded
            && build
                .send_limit(pmtud::BASE_PMTU as usize)
                .is_some_and(|limit| limit >= pmtud::BASE_PMTU as usize)
        {
            return Ok(false);
        }
        let padded = padded.min(limit);
        if frames.len() < padded {
            let needed = padded - frames.len();
            unsafe { frames.fill_exact(needed, frame::TYPE_PADDING) }?;
        }
    }
    let flags = &mut commit.flags;
    flags.set_flight(flags.is_eliciting());
    Ok(true)
}
