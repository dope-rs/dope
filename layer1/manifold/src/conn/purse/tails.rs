use dope::{limit, timer};
use o3::proof::outcome;
use std::{cell, num};

/// connections that we have closed and the kernel still holds, for their peers have not taken all
pub(super) struct Tails {
    /// closes that need no look at the kernel's own count
    left: cell::Cell<u32>,
    /// half of what the purse has paid for: between two looks nobody else adds to that count
    half: u32,
    workers: num::NonZeroU32,
    /// no look before that, behind one that found too many
    look: cell::Cell<timer::Due>,
}

impl Tails {
    pub(super) const fn new(cut: limit::Purse) -> Self {
        let half = cut.tails.div_ceil(2);
        Self {
            left: cell::Cell::new(half),
            half,
            workers: cut.workers,
            look: cell::Cell::new(timer::Due::PAST),
        }
    }

    pub(super) fn take(&self, now: timer::Tick) -> Result<(), outcome::Dry> {
        if self.left.get() == 0 {
            self.look(now);
        }
        let left = self.left.get().checked_sub(1).ok_or(outcome::Dry)?;
        self.left.set(left);
        Ok(())
    }

    #[cold]
    fn look(&self, now: timer::Tick) {
        if self.look.get().is_past(now) {
            use dope::limit::Memory;
            let held = Memory::orphans().unwrap_or(0);
            let held = held.div_ceil(self.workers.get());
            self.left.set(self.half.saturating_sub(held));
            if self.left.get() == 0 {
                use dope::timer::Span;
                self.look.set(now.after(Span::ms(1_000)));
            }
        }
    }
}
