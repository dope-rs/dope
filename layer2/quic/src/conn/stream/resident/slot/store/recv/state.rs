use std::mem;

use crate::conn::output::control::{self, kind};
use crate::conn::stream::resident::slot::store::recv::map::{self, views::Write};
use crate::conn::stream::state::receive::credits;
use crate::errors::Code;
use crate::stream;
use crate::wire::{frame, ranges::plan, varint};
use control::owner;

pub(super) enum Signal {
    Limit(Option<owner::Key<kind::StreamLimit>>),
    Stop(Code),
    Stopped(owner::Key<kind::StopSending>),
}

enum Phase {
    Open,
    Final,
    Reset,
}

pub(in crate::conn) struct State {
    delivered_to: u64,
    highest_offset: u64,
    phase: Phase,
    pub(in crate::conn) credit: credits::Window,
    pub(super) signal: Signal,
}

impl State {
    pub(in crate::conn::stream::resident::slot::store::recv) fn new() -> Self {
        Self {
            delivered_to: 0,
            highest_offset: 0,
            phase: Phase::Open,
            credit: credits::Window::new(),
            signal: Signal::Limit(None),
        }
    }

    pub(in crate::conn) fn high(&self) -> u64 {
        self.highest_offset
    }

    pub(in crate::conn) const fn delivered_to(&self) -> u64 {
        self.delivered_to
    }

    pub(in crate::conn) fn is_eof(&self) -> bool {
        self.final_size() == Some(self.delivered_to)
    }

    pub(in crate::conn) fn final_size(&self) -> Option<u64> {
        match self.phase {
            Phase::Open => None,
            Phase::Final | Phase::Reset => Some(self.highest_offset),
        }
    }

    pub(in crate::conn) fn reset(&mut self, end: u64) {
        self.highest_offset = end;
        self.phase = Phase::Reset;
    }

    pub(in crate::conn) fn is_reset(&self) -> bool {
        matches!(self.phase, Phase::Reset)
    }

    pub(in crate::conn::stream::resident::slot::store::recv) fn record(
        &mut self,
        end: u64,
        boundary: frame::Boundary,
    ) {
        self.highest_offset = self.highest_offset.max(end);
        if matches!(boundary, frame::Boundary::End) {
            self.phase = Phase::Final;
        }
    }

    pub(in crate::conn::stream::resident::slot::store::recv) fn recycle(&mut self) {
        self.delivered_to = 0;
        self.highest_offset = 0;
        self.phase = Phase::Open;
    }

    pub(in crate::conn) fn observe(
        &mut self,
        offset: varint::VarInt,
        record: plan::Record,
        boundary: frame::Boundary,
    ) {
        self.record(record.end(offset), boundary);
    }

    pub(super) fn replace(&mut self, ctrl: &mut control::State, signal: Signal) {
        match mem::replace(&mut self.signal, signal) {
            Signal::Limit(mut key) => ctrl.storage.remove(&mut key),
            Signal::Stopped(key) => ctrl.storage.remove(&mut Some(key)),
            Signal::Stop(_) => {}
        }
    }
}

pub(super) fn read<B: stream::Recv>(
    mut view: Write<'_, B>,
    dst: &mut Vec<u8>,
) -> Result<usize, stream::Capacity> {
    let count = <B::Ready as map::Queue<B>>::read_into(&mut view, dst)?;
    view.entry().state.delivered_to += count as u64;
    Ok(count)
}

pub(super) fn read_buffer<B: stream::Recv>(mut view: Write<'_, B>) -> Option<(B, usize)> {
    let bytes = <B::Ready as map::Queue<B>>::pop_front(&mut view)?;
    let count = bytes.as_ref().len();
    view.entry().state.delivered_to += count as u64;
    Some((bytes, count))
}

const _: () = assert!(mem::size_of::<Signal>() == 2 * mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<State>() == 7 * mem::size_of::<u64>());
