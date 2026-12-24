use dope_test::play;
use std::sync::atomic;

/// set when a row is left over for the next pass: one that writes on, one that reads on
pub(crate) static LEFT: [atomic::AtomicBool; 2] = [const { atomic::AtomicBool::new(false) }; 2];

/// the turns that each row left over has had, of those that write on and those that read on
#[derive(Default)]
pub(super) struct Left([[Option<u32>; 2]; 2]);

impl Left {
    /// a row is left over only if another had the share of the pass, and never twice
    pub(super) fn check(&mut self, left: [[Option<u32>; 2]; 2], is_small: bool) {
        use std::mem::replace;
        let before = replace(&mut self.0, left);
        for (seen, (left, before)) in LEFT.iter().zip(left.into_iter().zip(before)) {
            let count = left.iter().flatten().count();
            assert!(
                count == 0 || is_small,
                "its answer is sent, and it is held back"
            );
            assert!(count < 2, "nobody had the share of this pass");
            let mut rows = left.iter().zip(before);
            let twice = rows.any(|(now, before)| now.is_some() && *now == before);
            assert!(!twice, "left over a second time");
            use std::sync::atomic::Ordering;
            seen.fetch_or(count != 0, Ordering::Relaxed);
        }
    }
}

/// two rows queued for a window
#[derive(Default)]
pub(super) struct Line {
    pass: u32,
    /// the pass in which each joined, and whether it already had a window then
    joined: [Option<(u32, bool)>; 2],
}

impl Line {
    /// one submission: receives in queue order behind all answers; `waits`: rows still queued
    pub(super) fn check(&mut self, net: &play::Net, waits: [bool; 2]) {
        use dope_test::play::{Seen, What};
        const PICK: Seen = Seen::Asks(What::Pick);
        let turns = net.seen();
        // completions behind its first entry are read in the next pass
        let mut pass = self.pass;
        let mut asks = false;
        for (i, &(slot, seen)) in turns.iter().enumerate() {
            if matches!(seen, Seen::Asks(_)) {
                pass = self.pass + 1;
            }
            let Some(at @ (0 | 1)) = (slot as usize).checked_sub(2) else {
                continue;
            };
            let other = 1 - at;
            match seen {
                PICK => {
                    if let [Some(mine), Some(his)] = [self.joined[at], self.joined[other]]
                        && his < mine
                    {
                        let follows = turns[i..].contains(&(other as u32 + 2, PICK));
                        assert!(
                            !follows && !waits[other],
                            "received ahead of a row that was in the line before"
                        );
                    }
                    self.joined[at] = None;
                    asks = true;
                }
                Seen::Asks(What::Now | What::Send) => {
                    assert!(!asks, "an answer is behind a receive");
                }
                Seen::Asks(_) => {}
                Seen::Had | Seen::Dry => {
                    self.joined[at] = Some((pass, seen == Seen::Had));
                }
            }
        }
        for (joined, waits) in self.joined.iter_mut().zip(waits) {
            // a row with a full page is in no line, and joins it when it has room
            if !waits && joined.is_some_and(|joined| joined.0 <= self.pass) {
                *joined = None;
            }
        }
        self.pass += 1;
    }

    /// resets the row for a new client
    pub(super) const fn leave(&mut self, at: usize) {
        self.joined[at] = None;
    }
}
