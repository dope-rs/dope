use crate::conn::life;

/// counts passes to know which answers are out
#[derive(Clone, Copy)]
pub(crate) struct Pass {
    now: u32,
    /// passes whose answers may still be out, this one included
    out: u32,
}

impl Pass {
    pub(crate) const FIRST: Self = Self { now: 1, out: 1 };

    pub(crate) const fn word(self) -> u32 {
        self.now
    }

    /// whether the last answer of a row has completed
    pub(crate) const fn is_heard(self, row: life::Spoke) -> bool {
        self.now.wrapping_sub(row.word) >= self.out
    }

    /// whether a queued row that spoke at `one` stays ahead of a new one that spoke at `other`
    pub(crate) const fn is_ahead(self, one: life::Spoke, other: life::Spoke) -> bool {
        self.is_heard(one) || !self.is_heard(other) && one.word != self.now
    }

    /// the kernel has taken every entry, so all earlier answers have completed
    pub(crate) const fn told(&mut self) {
        self.out = 1;
    }

    /// ends the pass; sends complete in queue order: with no completion unread all are settled
    pub(crate) const fn over(&mut self, empty: Option<bool>) {
        match empty {
            Some(true) => self.out = 1,
            Some(false) => self.out = self.out.wrapping_add(1),
            // no answer of its rows leaves unheard
            None => {}
        }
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
