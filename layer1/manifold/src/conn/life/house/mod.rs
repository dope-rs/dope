//! a house with fewer seats than rows: a guest at rest pays for what he can cause alone, a seat for a turn and its answer
use dope::{limit, timer};
use o3::{data::line, proof::outcome};

mod bank;
mod chairs;
mod crowd;
mod gate;
mod mark;

pub(crate) use bank::Bank;
pub(crate) use chairs::Chairs;
pub(crate) use crowd::Crowd;
pub(crate) use gate::Gate;
pub(crate) use mark::Mark;

/// a window lies with the kernel only together with a free seat, so whoever is read has one
pub struct House {
    /// each guest who is here has a seat, and nobody waits for anything: there is nothing to do
    pub(crate) calm: bool,
    /// how many are here without one
    pub(crate) bare: u32,
    pub(crate) bank: Bank,
    pub(crate) chairs: Chairs,
    /// who stands; every other turn comes behind his
    pub(crate) line: Line,
    /// how many are `NEXT`
    next: u32,
    /// so many windows lie with the kernel while nobody stands: at most half of the seats, or a bell would find none
    pub(crate) cap: u32,
    /// earlier there is nothing to look for
    pub(crate) due: timer::Due,
}

/// rows one behind the other, the first first: each has one link, so it cannot stand twice
pub(crate) struct Line {
    pub(crate) own: line::Line<(), 0>,
    /// as many as the highest row that ever stood
    pub(crate) links: line::Rows<(), 1>,
}

impl Line {
    const BLANK: Self = Self {
        own: line::Line::BLANK,
        links: line::Rows::BLANK,
    };

    pub(crate) const fn is_empty(&self) -> bool {
        self.own.is_empty()
    }

    const fn len(&self) -> usize {
        self.own.len() as usize
    }

    fn front(&self) -> Option<u32> {
        use o3::data::line::Key;
        self.own.front().map(Key::number)
    }

    /// a row takes a place before all others, or behind them
    fn adds(&mut self, row: u32, is_first: bool) {
        while self.links.key(row).is_none() {
            let Ok(room) = self.links.room() else {
                use dope_sys::kernel::raw::Native;
                Native::invalid(format_args!("no link for row {row}"))
            };
            room.push(());
        }
        if let Some(link) = self.links.key(row) {
            let _ = if is_first {
                self.own.push_front(&mut self.links, link)
            } else {
                self.own.push_back(&mut self.links, link)
            };
        }
    }

    /// a row gives its place up, wherever that is
    fn less(&mut self, row: u32) {
        if let Some(link) = self.links.key(row) {
            self.own.remove(&mut self.links, link);
        }
    }
}

impl House {
    /// `None`: there is a seat for each row
    pub(crate) fn new(cut: &limit::House, rows: u32, windows: usize) -> Option<Box<Self>> {
        if cut.seats >= rows {
            return None;
        }
        // so many seats are there also when no more rows can come
        let least = (cut.size - cut.most) / u64::from(cut.seat);
        Some(Box::new(Self {
            calm: true,
            bare: 0,
            bank: Bank::new(cut, rows),
            chairs: Chairs::default(),
            line: Line::BLANK,
            next: 0,
            cap: (least / 2).clamp(1, windows as u64) as u32,
            due: timer::Due::NONE,
        }))
    }

    /// of a row that nobody has had yet
    pub(crate) const fn mark(own: Option<&Self>) -> Mark {
        match own {
            Some(_) => Mark::NONE,
            None => Mark::SITS,
        }
    }

    /// windows that will lie with the kernel at the end of the pass, where `out` do now: a calm house gives all back
    fn out(&self, out: u32) -> u32 {
        if self.calm { out.max(self.cap) } else { out }
    }

    /// a row for a guest at the door, beside `out` windows; `Dry`: he has to wait
    pub(crate) fn comes(&mut self, row: u32, price: u32, out: u32) -> Result<(), outcome::Dry> {
        let came = self.bank.comes(row, price, self.out(out));
        self.calm &= self.bank.wish == 0;
        came
    }

    /// a guest has come, and has a seat if there is one beside `out` windows
    pub(crate) fn opens(&mut self, mark: &mut Mark, sat: chairs::Sat, out: u32) {
        self.bare += 1;
        if self.bank.is_free(self.out(out)) {
            self.sit(mark, sat);
        } else {
            self.calm = false;
        }
    }

    /// a row sits down, on the seat of the window that it was read with, or on one that is free
    fn sit(&mut self, mark: &mut Mark, sat: chairs::Sat) {
        self.bank.sits();
        self.bare -= 1;
        mark.add(Mark::SITS);
        if !mark.contains(Mark::LISTED) {
            mark.add(Mark::LISTED);
            self.chairs.sat.push_back(sat);
        }
    }

    /// a row waits for a seat behind all who wait already
    fn stands(&mut self, mark: &mut Mark, why: Mark, row: u32) {
        if !mark.contains(Mark::STANDS) {
            self.line.adds(row, false);
        }
        mark.add(Mark::STANDS);
        mark.add(why);
        self.calm = false;
    }

    /// it stands no more
    fn parts(&mut self, mark: &mut Mark, row: u32) {
        mark.less(Mark::STANDS);
        self.line.less(row);
    }

    /// who goes takes his place with him, so the next guest of the row inherits nothing
    #[cold]
    #[inline(never)]
    fn quits(&mut self, mark: &mut Mark, row: u32) {
        let _ = self.heard(mark);
        self.parts(mark, row);
        self.frees(mark, row);
    }

    #[inline(always)]
    fn frees(&mut self, mark: &mut Mark, row: u32) {
        if mark.contains(Mark::SITS) {
            self.bank.rises();
        } else {
            self.bare -= 1;
        }
        mark.leave();
        self.bank.goes(row);
    }

    /// what a row was read for has come, or has not; `Dry`: it was not the first of the line
    fn heard(&mut self, mark: &mut Mark) -> Result<(), outcome::Dry> {
        if !mark.contains(Mark::NEXT) {
            return Err(outcome::Dry);
        }
        mark.less(Mark::NEXT);
        self.next -= 1;
        Ok(())
    }

    fn rises(&mut self, mark: &mut Mark) {
        mark.less(Mark::SITS);
        self.bare += 1;
        self.calm = false;
        self.bank.rises();
    }

    /// the guest of a row has gone, and all that he had comes back
    pub(crate) fn leaves(&mut self, mark: &mut Mark, row: u32) {
        if mark.contains(Mark::WAITS) {
            self.quits(mark, row);
        } else {
            self.frees(mark, row);
        }
    }

    /// whether each guest who is here has a seat of the house, and the kernel as many windows as it may have
    fn is_calm(&self, out: u32) -> bool {
        let is_still = self.line.is_empty() && self.next == 0 && self.bank.wish == 0;
        is_still && self.bare == 0 && self.bank.gifts == 0 && out >= self.cap
    }

    /// how many seats are wanted beside those that are free, or asked for, and beside `out` windows
    fn lacks(&self, out: u32) -> usize {
        let wants = self.line.len() + (self.cap.max(out) + self.bank.wants()) as usize;
        wants.saturating_sub(self.bank.free() as usize + self.chairs.asked.len())
    }

    /// how many of those who stand will find no seat that comes back by itself, beside `out` windows
    fn poor(&self, out: u32) -> usize {
        let free = self.bank.free().saturating_sub(out) as usize;
        let taken = free + self.chairs.asked.len();
        self.line.len().saturating_sub(taken)
    }
}
