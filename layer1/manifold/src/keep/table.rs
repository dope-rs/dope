use crate::{
    io,
    keep::{self, lines},
};
use dope::timer;

/// up to `ROWS` works, each with its own due and bells, and owing in a row of its own
pub struct Table<T, const ROWS: u32> {
    works: Vec<T>,
    lines: lines::Lines,
    base: u32,
}

impl<T, const ROWS: u32> Table<T, ROWS> {
    fn member(&mut self, spot: lines::Spot) -> Option<keep::Member<'_, T>> {
        let own = self.works.get_mut(spot.row() as usize)?;
        let lines = &mut self.lines;
        Some(keep::Member { own, lines, spot })
    }

    pub const fn count(&self) -> u32 {
        self.lines.count()
    }

    /// a new row, which is [`late`](Self::late) behind `due` if nobody sets another
    pub fn open<'d, H>(&mut self, host: &mut H, due: timer::Due) -> Option<keep::Member<'_, T>>
    where
        T: keep::Keep<'d, H>,
    {
        let mut spot = self.lines.open(None);
        if spot.is_none() {
            let row = self.works.len() as u32;
            if row == ROWS {
                return None;
            }
            let part = 1 + self.base + row * (1 + T::BITS);
            spot = self.lines.open(Some(part));
            let mut setup = keep::Setup::new();
            setup.bits(part);
            self.works.push(T::make(host, &mut setup));
        }
        let mut member = self.member(spot?)?;
        member.set(due);
        Some(member)
    }

    pub fn at(&mut self, row: u32) -> Option<keep::Member<'_, T>> {
        let spot = self.lines.at(row)?;
        self.member(spot)
    }

    pub fn late(&mut self, now: timer::Tick) -> Option<keep::Member<'_, T>> {
        let spot = self.lines.late(now)?;
        self.member(spot)
    }

    pub const fn due(&self) -> timer::Due {
        self.lines.due()
    }

    pub fn first(&mut self) -> Option<keep::Member<'_, T>> {
        let spot = self.lines.first()?;
        self.member(spot)
    }

    pub const fn waits(&self) -> u32 {
        self.lines.waits()
    }

    pub fn ready(&mut self) -> Option<keep::Member<'_, T>> {
        let spot = self.lines.ready()?;
        self.member(spot)
    }
}

impl<'d, H, T: keep::Keep<'d, H>, const ROWS: u32> keep::Kept<'d, H> for Table<T, ROWS> {
    const BITS: u32 = ROWS * (1 + T::BITS);

    fn reserve(host: &mut H, count: u32) {
        T::reserve(host, count * ROWS);
    }

    fn make(_: &mut H, setup: &mut keep::Setup) -> Self {
        Self {
            works: Vec::with_capacity(ROWS as usize),
            lines: lines::Lines::new(ROWS),
            base: setup.bits(Self::BITS),
        }
    }

    fn rung(&mut self, bit: Option<u32>, host: &mut H) {
        let Some(bit) = bit else { return };
        let width = 1 + T::BITS;
        if let Some(mut member) = self.at(bit / width) {
            let bit = (bit % width).checked_sub(1);
            member.own.rung(bit, host);
            member.call();
        }
    }

    fn settle(&mut self, host: &mut H, seen: &io::Seen<'_, 'd>) {
        while let Some(row) = self.lines.back() {
            if let Some(own) = self.works.get_mut(row as usize) {
                let seen = io::Seen {
                    row: seen.row + row,
                    ..*seen
                };
                own.settle(host, &seen);
            }
        }
    }

    fn quit(&mut self, host: &mut H) {
        while let Some(member) = self.first() {
            member.close(host);
        }
        self.lines.rest();
    }

    fn free(self, host: &mut H) {
        for work in self.works {
            work.free(host);
        }
    }
}
