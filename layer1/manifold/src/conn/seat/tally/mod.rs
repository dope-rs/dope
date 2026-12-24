use crate::conn::seat;
use o3::proof::outcome;

pub(super) mod line;

/// what a turn that sends less takes from the share of a pass
const LEAST: u32 = 512;

/// what the turns of all rows add up to
pub struct Tally {
    /// bytes taken since memory was last checked
    pub(crate) growth: u64,
    /// bytes that turns have sent, copied or lent, wrapping
    pub(crate) said: usize,
    /// what rows that only continue took of this pass: bytes sent, and receives
    pub(crate) used: [u32; 2],
    pub(crate) line: seat::Line,
}

impl Tally {
    pub(crate) fn new(rows: usize) -> Self {
        Self {
            growth: 0,
            said: 0,
            used: [0; 2],
            line: seat::Line::new(rows),
        }
    }

    /// counts a turn that a row has behind its own answer
    pub(crate) const fn turn(&mut self) {
        self.used[0] = self.used[0].saturating_add(LEAST);
    }

    /// the same, if the row may have it at once; `Dry`: the share is used up, or somebody stands before it
    pub(crate) fn go(&mut self, share: u32) -> Result<(), outcome::Dry> {
        if self.line.after.is_empty() && self.used[0] < share {
            self.turn();
            Ok(())
        } else {
            Err(outcome::Dry)
        }
    }

    /// what `sent` compares with: bytes said, and the share used
    pub(crate) const fn mark(&self) -> (usize, u32) {
        (self.said, self.used[0])
    }

    /// counts what a turn behind its own answer has sent since `mark`, if there was one
    pub(crate) const fn sent(&mut self, (said, used): (usize, u32)) {
        if self.used[0] != used {
            let more = (self.said.wrapping_sub(said) as u32).saturating_sub(LEAST);
            self.used[0] = self.used[0].saturating_add(more);
        }
    }

    /// counts one of `most` receives; `Dry` as for a turn
    pub(crate) fn hear(&mut self, most: u32) -> Result<(), outcome::Dry> {
        if self.line.over.is_empty() && self.used[1] < most {
            self.used[1] += 1;
            Ok(())
        } else {
            Err(outcome::Dry)
        }
    }
}
