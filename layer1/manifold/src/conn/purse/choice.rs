use crate::conn;
use dope::timer;
use o3::proof::outcome;

/// what a door asks of the purse when it has to choose
#[derive(Clone, Copy)]
pub(crate) struct Choice<'d>(pub(super) conn::Ranks<'d>);

impl Choice<'_> {
    /// how long a row has moved less than a part of what it holds
    pub(crate) fn still(self, row: u32, now: timer::Tick) -> timer::Span {
        let Some((pot, row)) = self.0.pot(row) else {
            return timer::Span::ZERO;
        };
        let mut ranks = pot.guests.ranks.borrow_mut();
        let rank = ranks.get_mut(row as usize);
        rank.map_or(timer::Span::ZERO, |rank| rank.still(now))
    }

    /// whether a wish may have so much: a quarter of each bound stays for what has to be
    pub(crate) fn can_grow(self, size: u32) -> bool {
        let purse = self.0.purse;
        purse.is_none_or(|purse| purse.0.sums.can_grow(size))
    }

    /// a number below `count` that nobody can foretell
    pub(crate) fn draw(self, count: usize) -> usize {
        let purse = self.0.purse;
        purse.map_or(0, |purse| purse.0.guests.draw(count))
    }

    /// how many asked and got nothing since this was last read
    pub(crate) fn refused(self) -> u32 {
        let purse = self.0.purse;
        purse.map_or(0, |purse| purse.0.sums.refused.take())
    }

    /// closes a connection whose peer may not have taken all; `Dry`: too many of them are still held
    pub(crate) fn tail(self, now: timer::Tick) -> Result<(), outcome::Dry> {
        let purse = self.0.purse;
        purse.map_or(Ok(()), |purse| purse.0.tails.take(now))
    }

    /// receive windows that are covered, of `size` bytes each; one always, or a worker could stay deaf
    pub(crate) fn windows(self, size: usize) -> usize {
        let purse = self.0.purse;
        purse.map_or(usize::MAX, |purse| (purse.0.sums.left() / size).max(1))
    }
}
