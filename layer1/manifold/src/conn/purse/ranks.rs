use crate::conn::{self, purse};
use dope::timer;
use std::rc;

/// where the rows of a kind stand in their worker's purse; empty for rows that we dial, which are no strangers
#[derive(Clone, Copy)]
pub struct Ranks<'d> {
    pub(super) purse: Option<&'d conn::Purse>,
    pub(super) first: u32,
    pub(super) rows: u32,
}

impl<'d> Ranks<'d> {
    pub const NONE: Self = Self {
        purse: None,
        first: 0,
        rows: 0,
    };

    /// the ranks from this row on
    #[must_use]
    pub const fn at(self, row: u32) -> Self {
        Self {
            first: self.first + row,
            rows: self.rows.saturating_sub(row),
            ..self
        }
    }

    pub(super) fn pot(&self, row: u32) -> Option<(&rc::Rc<purse::Pot>, u32)> {
        self.purse.map(|purse| (&purse.0, self.first + row))
    }

    /// whether `lend` has so much now
    pub fn is_free(&self, size: u32) -> bool {
        self.spare() >= size as usize
    }

    /// how much `lend` would give now
    pub fn spare(&self) -> usize {
        self.purse.map_or(usize::MAX, |purse| purse.0.sums.spare())
    }

    /// room for what the row has not paid for: only out of what is free now, and at most half the pool for all
    pub fn lend(&self, row: u32, size: u32, now: timer::Tick) -> Option<conn::Loan> {
        let Some((pot, row)) = self.pot(row) else {
            return Some(conn::Loan::free(size));
        };
        if !self.is_free(size) {
            pot.sums.refused.update(|count| count + 1);
            return None;
        }
        Some(pot.take((row, size), purse::Kind::Given, now))
    }

    /// a gift that `is_free` has promised in this turn
    pub fn owe(&self, row: u32, size: u32, now: timer::Tick) -> conn::Loan {
        match self.pot(row) {
            Some((pot, row)) => pot.take((row, size), purse::Kind::Given, now),
            None => conn::Loan::free(size),
        }
    }

    /// room for `size` bytes that the row has just moved
    pub fn earn(&self, row: u32, size: u32, now: timer::Tick) -> conn::Loan {
        match self.pot(row) {
            Some((pot, row)) => pot.take((row, size), purse::Kind::Paid, now),
            None => conn::Loan::free(size),
        }
    }

    /// what a door asks when it has to choose
    pub(crate) const fn choice(self) -> purse::Choice<'d> {
        purse::Choice(self)
    }

    pub(crate) const fn owner(self, row: u32, now: timer::Tick) -> conn::Owner<'d> {
        conn::Owner {
            purse: self,
            row,
            now,
        }
    }

    /// whether any row holds more than its seat has paid for
    #[inline]
    pub(crate) fn is_used(&self) -> bool {
        self.purse
            .is_some_and(|purse| purse.0.sums.is_used() || !purse.0.roads.is_empty())
    }

    /// `count` bytes have passed on the row, in either direction
    pub fn moved(&self, row: u32, count: u32, _: timer::Tick) {
        if let Some((pot, row)) = self.pot(row)
            && let Some(rank) = pot.guests.ranks.borrow_mut().get_mut(row as usize)
        {
            rank.moved = rank.moved.saturating_add(count);
        }
    }

    /// whether a row holds no loan
    pub fn is_bare(&self, row: u32) -> bool {
        self.pot(row).is_none_or(|(pot, row)| {
            use crate::conn::purse::Rank;
            let ranks = pot.guests.ranks.borrow();
            ranks.get(row as usize).is_none_or(Rank::is_bare)
        })
    }

    /// the row's guest has gone; what it still holds counts for nobody
    pub fn leave(&self, row: u32) {
        if self.is_used()
            && let Some((pot, row)) = self.pot(row)
        {
            pot.roads.end(row);
            pot.leave(row);
        }
    }

    /// whether somebody has to go
    #[inline(always)]
    pub fn is_short(&self) -> bool {
        self.purse.is_some_and(|purse| purse.0.is_low.get())
    }

    /// who of these rows goes now, while the pool is short; its loans count for nobody from here on
    pub fn next(&self, now: timer::Tick, still: timer::Span) -> Option<u32> {
        let pot = &self.purse?.0;
        let row = match pot.guests.goes.take() {
            Some(row) => row,
            None => match pot.next(now, still) {
                Some(row) => {
                    pot.leave(row);
                    row
                }
                None => {
                    let is_calm = pot.sums.is_calm() && pot.roads.is_told();
                    pot.is_low.set(!is_calm);
                    return None;
                }
            },
        };
        let own = row.checked_sub(self.first).filter(|&row| row < self.rows);
        if own.is_none() {
            // a row of another kind, which asks in this pass or in the next
            pot.guests.goes.set(Some(row));
        }
        own
    }

    /// what a row moves in `span`; nought if it holds nothing
    pub fn pace(&self, row: u32, now: timer::Tick, span: timer::Span) -> u64 {
        self.pot(row).map_or(0, |(pot, row)| {
            let ranks = pot.guests.ranks.borrow();
            let rank = ranks.get(row as usize).filter(|rank| !rank.is_bare());
            rank.map_or(0, |rank| rank.pace(now, span))
        })
    }
}
