use crate::conn::life;
use dope::{limit, random, timer};
use std::{cell, rc};

mod choice;
mod debt;
mod guests;
pub(super) mod kept;
pub(super) mod loan;
mod look;
pub(super) mod owner;
mod rank;
pub(super) mod ranks;
mod road;
mod sums;
mod tails;
mod width;

pub(crate) use choice::Choice;
pub(crate) use guests::Guests;
pub(crate) use rank::Rank;
pub(crate) use road::Roads;
pub(crate) use sums::Sums;

/// what a loan is for; neither kind takes more than half the pool from the other
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    /// bytes that the row has just moved
    Paid,
    /// what we make for it
    Given,
}

/// the memory that strangers may fill through one worker, beyond their seats
pub struct Purse(pub(crate) rc::Rc<Pot>);

pub(crate) struct Pot {
    pub(crate) sums: Sums,
    pub(crate) guests: Guests,
    /// whether a pass has to ask who goes, or whose width is new
    is_low: cell::Cell<bool>,
    tails: tails::Tails,
    /// what rows and seats may take; the first kind behind a door has it
    cut: limit::Purse,
    is_let: cell::Cell<bool>,
    /// what the kernel holds of them beyond their seats
    roads: road::Store,
}

impl Purse {
    pub fn new(cut: limit::Purse, seed: &random::Seed) -> Self {
        Self(rc::Rc::new(Pot {
            sums: Sums::new(cut.pool),
            guests: Guests::new(seed),
            is_low: cell::Cell::new(false),
            tails: tails::Tails::new(cut),
            cut,
            is_let: cell::Cell::new(false),
            roads: road::Store::default(),
        }))
    }

    /// takes room for somebody with a bound of its own, before the doors open; at most an eighth of what is there
    pub fn buy(&self, most: u64) -> u64 {
        self.0.sums.buy(most)
    }

    /// `None`: there is a seat for each row of this kind
    pub(crate) fn house(&self, rows: u32, windows: usize) -> Option<Box<life::House>> {
        if self.0.is_let.replace(true) {
            return None;
        }
        life::House::new(&self.0.cut.house, rows, windows)
    }

    pub(crate) fn seats(&self) -> u32 {
        self.0.cut.house.seats
    }

    /// what a row takes that comes in by the dearest door
    pub(crate) fn row(&self) -> u32 {
        self.0.cut.house.row
    }

    /// whether a gift of `size` stays when it is the only one
    pub fn is_ample(&self, size: u32) -> bool {
        self.0.sums.is_ample(size)
    }

    /// places for the rows of a kind
    pub fn ranks(&self, rows: u32) -> ranks::Ranks<'_> {
        ranks::Ranks {
            purse: Some(self),
            first: self.0.guests.open(rows),
            rows,
        }
    }
}

impl Drop for Purse {
    /// what the kernel holds of its rows is lent by the purse that it lies in, and would keep it for ever
    fn drop(&mut self) {
        drop(self.0.roads.book.take());
    }
}

impl Pot {
    /// has the pass look at the purse
    fn call(&self) {
        self.is_low.set(true);
    }

    fn take(
        self: &rc::Rc<Self>,
        (row, size): (u32, u32),
        kind: Kind,
        now: timer::Tick,
    ) -> loan::Loan {
        if self.sums.take(kind, size).is_err() {
            self.call();
        }
        loan::Loan {
            pot: Some(self.clone()),
            turn: self.guests.at(row).take(kind, size, now),
            row,
            size,
            kind,
        }
    }

    /// what comes back; it counts for its row only while that has the same guest
    fn back(&self, (row, turn): (u32, u32), size: u32, kind: Kind) {
        let mut ranks = self.guests.ranks.borrow_mut();
        let rank = ranks.get_mut(row as usize);
        let from = match rank.filter(|rank| rank.turn == turn) {
            Some(rank) => {
                rank.held[kind as usize] -= size;
                &self.sums.held
            }
            None => &self.sums.coming,
        };
        Sums::back(from, kind, size);
    }

    /// the guest of a row goes, and what it holds is on its way back
    fn leave(&self, row: u32) {
        let mut ranks = self.guests.ranks.borrow_mut();
        let rank = ranks.get_mut(row as usize);
        if let Some(rank) = rank.filter(|rank| !rank.is_bare()) {
            self.sums.leave(rank.leave());
        }
    }

    /// who has to go, if anybody
    fn next(&self, now: timer::Tick, still: timer::Span) -> Option<u32> {
        let guests = &self.guests;
        let (mut look, mut ranks) = (guests.look.borrow_mut(), guests.ranks.borrow_mut());
        let Some(kinds) = self.sums.need() else {
            // so that it is known when need comes
            look.keep(&mut ranks, now, still);
            return None;
        };
        let mut kinds = kinds.into_iter();
        kinds.find_map(|kind| look.next(&mut ranks, kind, (now, still), |most| guests.draw(most)))
    }
}
