use crate::conn::life;

/// counts passes to know which answers are out
#[derive(Clone, Copy)]
pub struct Pass {
    now: u32,
    /// passes whose answers may still be out, this one included
    out: u32,
}

impl Pass {
    pub(crate) const FIRST: Self = Self { now: 1, out: 1 };

    pub(crate) const fn word(self) -> life::Spoke {
        life::Spoke(self.now)
    }

    /// whether the last answer of a row has completed
    pub(crate) const fn is_heard(self, row: life::Spoke) -> bool {
        self.now.wrapping_sub(row.0) >= self.out
    }

    /// whether a queued row that spoke at `one` stays ahead of a new one that spoke at `other`
    pub(crate) const fn is_ahead(self, one: life::Spoke, other: life::Spoke) -> bool {
        self.is_heard(one) || !self.is_heard(other) && one.0 != self.now
    }

    /// the kernel has taken every entry, so all earlier answers have completed
    pub(crate) const fn told(&mut self) {
        self.out = 1;
    }

    /// ends the pass; sends complete in queue order: with no completion unread all are settled
    pub(crate) const fn over(&mut self, empty: bool) {
        self.out = if empty { 1 } else { self.out.wrapping_add(1) };
        self.now = self.now.wrapping_add(1);
    }
}

/// carried from one pass to the next
pub(crate) struct Round {
    pub(crate) pass: Pass,
    /// the rung row that found no room; the next pass starts there
    pub(crate) turn: u32,
    /// the worker is stopping
    pub(crate) leaves: bool,
}
