use crate::conn::purse::{self, look};
use dope::random;
use std::cell;

/// what each row holds, and who goes when it is too much
pub(crate) struct Guests {
    /// rows of all kinds
    rows: cell::Cell<u32>,
    /// of all up to the last that had a loan
    pub(crate) ranks: cell::RefCell<Vec<purse::Rank>>,
    pub(super) look: cell::RefCell<look::Look>,
    /// who has to go, and belongs to a kind that has not asked yet
    pub(crate) goes: cell::Cell<Option<u32>>,
    lot: random::Root,
    /// draws so far
    pub(crate) drawn: cell::Cell<u64>,
}

impl Guests {
    pub(super) fn new(seed: &random::Seed) -> Self {
        use dope::random::Domain;
        Self {
            rows: cell::Cell::new(0),
            ranks: cell::RefCell::default(),
            look: cell::RefCell::default(),
            goes: cell::Cell::new(None),
            lot: random::Root::from_seed(seed, Domain::new(*b"purselot", 0)),
            drawn: cell::Cell::new(0),
        }
    }

    /// places for `rows` more; returns the first
    pub(super) fn open(&self, rows: u32) -> u32 {
        let first = self.rows.get();
        self.rows.set(first + rows);
        // nobody touches them before their first loan
        let mut ranks = self.ranks.borrow_mut();
        ranks.reserve(self.rows.get() as usize);
        first
    }

    pub(super) fn at(&self, row: u32) -> cell::RefMut<'_, purse::Rank> {
        let mut ranks = self.ranks.borrow_mut();
        if ranks.len() <= row as usize {
            ranks.resize(row as usize + 1, purse::Rank::default());
        }
        cell::RefMut::map(ranks, |ranks| &mut ranks[row as usize])
    }

    /// a number below `count` that nobody can foretell
    pub(super) fn draw(&self, count: usize) -> usize {
        let at = self.drawn.get();
        self.drawn.set(at + 1);
        let word = u128::from(self.lot.word(at));
        ((word * count as u128) >> u64::BITS) as usize
    }
}
