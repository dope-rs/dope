use crate::conn::purse;
use dope::timer;

/// a part of what a row holds, that it has to move to be no longer still
const PART: u32 = 16;

/// what one row holds, and what has passed on it since a mark
#[derive(Clone, Copy, Default)]
pub(crate) struct Rank {
    /// how many guests with loans have gone
    pub(crate) turn: u32,
    /// by kind
    pub(crate) held: [u32; 2],
    pub(crate) moved: u32,
    pub(crate) mark: Option<timer::Tick>,
}

impl Rank {
    pub(super) const fn is_bare(&self) -> bool {
        self.held[0] | self.held[1] == 0
    }

    /// returns which guest this is
    pub(super) fn take(&mut self, kind: purse::Kind, size: u32, now: timer::Tick) -> u32 {
        if self.is_bare() {
            (self.moved, self.mark) = (0, Some(now));
        }
        self.held[kind as usize] += size;
        self.turn
    }

    /// returns what it held
    pub(super) fn leave(&mut self) -> [u32; 2] {
        use std::mem::take;
        let turn = self.turn.wrapping_add(1);
        let Self { held, .. } = take(self);
        self.turn = turn;
        held
    }

    /// how long it has moved less than a part of what it holds; who has moved more begins anew
    pub(super) fn still(&mut self, now: timer::Tick) -> timer::Span {
        let held = self.held[0].saturating_add(self.held[1]);
        if self.moved >= held / PART {
            (self.moved, self.mark) = (0, Some(now));
        }
        self.mark.map_or(timer::Span::ZERO, |mark| now.since(mark))
    }

    /// what it moves in `span`
    pub(super) fn pace(&self, now: timer::Tick, span: timer::Span) -> u64 {
        let age = self.mark.map_or(0, |mark| now.since(mark).get());
        u64::from(self.moved) * span.get() / age.max(span.get()).max(1)
    }
}

const _: () = assert!(size_of::<Rank>() == 24);
