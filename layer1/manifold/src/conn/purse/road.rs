use crate::conn::{self, purse::width};
use dope::{queue, timer};
use std::{cell, collections};

/// between two looks for rows that rest
const PAUSE: timer::Span = timer::Span::ms(250);

/// how wide the kernel holds the rows of a worker open beyond their seats
#[derive(Default)]
pub(super) struct Store {
    pub(super) book: cell::RefCell<Book>,
    /// how many rows have a road, and what all of them hold
    count: cell::Cell<u32>,
    held: cell::Cell<i64>,
    /// a wish was refused; who rests gives back what he does not need, asked not before `pause`
    is_tight: cell::Cell<bool>,
    pause: cell::Cell<Option<timer::Due>>,
}

/// most rows never have a road
#[derive(Default)]
pub(super) struct Book {
    /// as long as the last row that ever had one
    rows: Vec<Option<Box<Road>>>,
    /// rows whose width the kernel has to hear
    new: collections::VecDeque<u32>,
}

pub(super) struct Road {
    pub(super) come: width::Width,
    pub(super) gone: width::Width,
    rests: Rests,
}

/// how a row that rests gives its widths back: the kernel must hold nothing for it any more
#[derive(Clone, Copy, PartialEq)]
enum Rests {
    No,
    /// the kernel has to be asked
    Asks,
    Asked,
}

/// the rows of a kind
pub(crate) struct Roads<'d>(pub(crate) conn::Ranks<'d>);

impl Store {
    pub(super) const fn is_empty(&self) -> bool {
        self.count.get() == 0
    }

    /// whether the kernel has heard every width
    pub(super) fn is_told(&self) -> bool {
        self.book.borrow().new.is_empty()
    }

    /// whether they may hold so much more of a pool, a quarter of it at the most
    pub(super) const fn has_room(&self, more: u32, pool: i64) -> bool {
        self.held.get() + more as i64 <= pool / 4
    }

    pub(super) fn hold(&self, more: u32) {
        self.held.update(|held| held + i64::from(more));
    }

    /// a wish has been refused
    pub(super) fn refuse(&self) {
        self.is_tight.set(true);
    }

    /// a row that rested gives its widths back
    pub(super) fn home(&self, road: &mut Road, now: timer::Tick) {
        let held = road.held();
        road.home(now);
        self.held.update(|all| all - held + road.held());
    }

    /// the road of a row, which begins here
    pub(super) fn road<'b>(&self, book: &'b mut Book, at: u32, now: timer::Tick) -> &'b mut Road {
        while book.rows.len() <= at as usize {
            book.rows.push(None);
        }
        match &mut book.rows[at as usize] {
            Some(road) => road,
            none => {
                self.count.update(|count| count + 1);
                none.insert(Box::new(Road::new(now)))
            }
        }
    }

    /// the guest of a row has gone, and gives back what the kernel held for it
    pub(super) fn end(&self, at: u32) {
        if !self.is_empty()
            && let Some(road) = self.book.borrow_mut().rows.get_mut(at as usize)
            && let Some(road) = road.take()
        {
            self.count.update(|count| count - 1);
            self.held.update(|all| all - road.held());
        }
    }
}

impl Book {
    pub(super) fn get(&mut self, at: u32) -> Option<&mut Road> {
        self.rows.get_mut(at as usize)?.as_deref_mut()
    }

    /// queues a row whose width the kernel has to hear; whether it has to
    pub(super) fn is_new(&mut self, at: u32) -> bool {
        let is_new = self
            .get(at)
            .is_some_and(|road| road.come.is_new() || road.gone.is_new());
        if is_new {
            self.new.push_back(at);
        }
        is_new
    }
}

impl Roads<'_> {
    /// whether who rests should give back what somebody else was refused
    pub(crate) fn is_tight(&self, now: timer::Tick) -> bool {
        use crate::conn::Purse;
        let Some(Purse { 0: pot }) = self.0.purse else {
            return false;
        };
        let Store {
            is_tight, pause, ..
        } = &pot.roads;
        let is_due = is_tight.get() && pause.get().is_none_or(|due| due.is_past(now));
        if is_due {
            is_tight.set(false);
            pause.set(Some(now.after(PAUSE)));
        }
        is_due
    }

    /// the first from `row` on that holds more than its seat has paid for
    pub(crate) fn wide(&self, row: u32) -> Option<u32> {
        let book = self.0.purse?.0.roads.book.borrow();
        let end = book.rows.len().min((self.0.first + self.0.rows) as usize);
        let mut own = self.0.first + row..end as u32;
        let is_wide = |&at: &u32| {
            book.rows[at as usize]
                .as_ref()
                .is_some_and(|road| road.held() != 0)
        };
        Some(own.find(is_wide)? - self.0.first)
    }

    /// the next whose width the kernel has to hear
    pub(crate) fn untold(&self) -> Option<u32> {
        let mut book = self.0.purse?.0.roads.book.borrow_mut();
        let row = book.new.front()?.checked_sub(self.0.first);
        let row = row.filter(|&row| row < self.0.rows)?;
        book.new.pop_front();
        Some(row)
    }
}

impl Road {
    const fn new(now: timer::Tick) -> Self {
        use crate::conn::purse::width::Way;
        Self {
            come: width::Width::new(Way::Come, now),
            gone: width::Width::new(Way::Gone, now),
            rests: Rests::No,
        }
    }

    /// what the kernel holds for the row beyond its seat
    fn held(&self) -> i64 {
        i64::from(self.come.held()) + i64::from(self.gone.held())
    }

    /// the longest send that the row may give the kernel, which it needs now
    pub(super) const fn most(&mut self) -> usize {
        use crate::{conn::purse::width::SEGMENT, io::tcp::PIECE};
        self.rests = Rests::No;
        let size = self.gone.size();
        if size >= SEGMENT {
            usize::MAX
        } else if size as usize > PIECE {
            size as usize
        } else {
            PIECE
        }
    }

    pub(super) fn set(&mut self) -> Option<queue::Set> {
        match self.come.set() {
            None => self.gone.set(),
            set => set,
        }
    }

    /// the row rests: the kernel is to be asked whether it still holds something for it
    pub(super) const fn rest(&mut self) {
        self.rests = Rests::Asks;
    }

    /// whether that has to be asked now
    pub(super) fn is_asked(&mut self) -> bool {
        let is_asked = self.rests == Rests::Asks;
        if is_asked {
            self.rests = Rests::Asked;
        }
        is_asked
    }

    /// it holds nothing, and the row has needed no width since: its loans come back
    fn home(&mut self, now: timer::Tick) {
        if self.rests == Rests::Asked {
            self.rests = Rests::No;
            self.come.home(now);
            self.gone.home(now);
        }
    }
}
