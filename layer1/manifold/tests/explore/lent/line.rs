use dope_test::play;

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
        self.pass += 1;
    }

    /// resets the row for a new client
    pub(super) const fn leave(&mut self, at: usize) {
        self.joined[at] = None;
    }
}
