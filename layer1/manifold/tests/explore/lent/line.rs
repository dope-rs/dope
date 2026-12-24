use crate::lent;
use dope_test::play;
use std::sync::atomic;

/// the most rows at once: left over by a pass with more to write, with more to read; and without a window
pub(crate) static MOST: [atomic::AtomicUsize; 3] = [const { atomic::AtomicUsize::new(0) }; 3];

/// rows left over by the last pass with the turns they have had, the oldest first; two lines as in `MOST`
#[derive(Default)]
pub(super) struct Left([Vec<(u32, u32)>; 2]);

impl Left {
    /// a row is left over only behind the share of a pass; the oldest goes first, and nobody overtakes
    pub(super) fn check(&mut self, left: [Vec<(u32, u32)>; 2], is_small: bool) {
        use std::mem::replace;
        let before = replace(&mut self.0, left);
        for (seen, (left, before)) in MOST.iter().zip(self.0.iter().zip(before)) {
            assert!(
                left.is_empty() || is_small,
                "its answer is sent, and it is held back"
            );
            let mut still = before.clone();
            still.retain(|row| left.contains(row));
            assert!(
                before.is_empty() || still.len() < before.len(),
                "the oldest is left over a second time"
            );
            assert!(
                before.ends_with(&still) && left.starts_with(&still),
                "a later row went first"
            );
            seen.fetch_max(left.len(), atomic::Ordering::Relaxed);
        }
    }
}

/// the rows queued for a window
#[derive(Default)]
pub(super) struct Line {
    pass: u32,
    /// the pass that read the last landing of each, and whether that had found a window
    joined: [Option<(u32, bool)>; lent::ROWS],
}

impl Line {
    fn join(&mut self, pass: u32, turns: &[(u32, play::Seen)]) {
        for &(slot, seen) in turns {
            if let Some(at @ 0..lent::ROWS) = (slot as usize).checked_sub(2)
                && matches!(seen, play::Seen::Had | play::Seen::Dry)
            {
                self.joined[at] = Some((pass, seen == play::Seen::Had));
            }
        }
        let dry = self.joined.iter().flatten().filter(|(_, had)| !had);
        let [.., most] = &MOST;
        most.fetch_max(dry.count(), atomic::Ordering::Relaxed);
    }

    /// one submission, `read` in front of it: receives by age behind all answers; `waits`: rows still queued
    pub(super) fn check(
        &mut self,
        read: &[(u32, play::Seen)],
        turns: &[(u32, play::Seen)],
        waits: [bool; lent::ROWS],
    ) {
        use dope_test::play::What;
        self.join(self.pass, read);
        let asked = |what| move |turn: &&(u32, play::Seen)| turn.1 == play::Seen::Asks(what);
        let picks: Vec<_> = turns.iter().filter(asked(What::Pick)).collect();
        for (i, (slot, _)) in picks.iter().enumerate() {
            let Some(at @ 0..lent::ROWS) = (*slot as usize).checked_sub(2) else {
                continue;
            };
            let mine = self.joined[at].take();
            for (other, joined) in self.joined.iter().enumerate() {
                let is_older = joined.is_some_and(|joined| mine.is_some_and(|mine| joined < mine));
                let follows = picks[i..].iter().any(|pick| pick.0 as usize == other + 2);
                assert!(
                    !is_older || !follows && !waits[other],
                    "received ahead of a row that was in the line before"
                );
            }
        }
        let first = turns.iter().position(|turn| asked(What::Pick)(&turn));
        let mut behind = turns[first.unwrap_or(turns.len())..].iter();
        assert!(
            !behind.any(|turn| asked(What::Now)(&turn) || asked(What::Send)(&turn)),
            "an answer is behind a receive"
        );
        for (joined, waits) in self.joined.iter_mut().zip(waits) {
            // a row with a full page is in no line, and joins it when it has room
            if !waits {
                *joined = None;
            }
        }
        self.pass += 1;
        self.join(self.pass, turns);
    }

    /// resets the row for a new client
    pub(super) const fn leave(&mut self, at: usize) {
        self.joined[at] = None;
    }
}
