use crate::conn;
use dope::limit;
use o3::proof::outcome;

/// where one more wants to come in, others stand behind him: so many rows are made at once
const WAVE: u64 = 16;

/// the bytes of a house: rows and seats take them out of one sum
pub(crate) struct Bank {
    /// what neither a row nor a seat has
    pub(crate) left: u64,
    /// how much of that rows may still take: some is never theirs
    pub(crate) most: u64,
    /// what a seat takes
    pub(crate) seat: u64,
    /// what each row has paid, by the door that it came in by
    pub(crate) paid: Vec<u32>,
    /// seats that the pool has given beside
    pub(crate) gifts: u32,
    /// so many seats of others are wanted for who comes in
    pub(crate) wish: u32,
}

impl Bank {
    pub(super) fn new(cut: &limit::House, rows: u32) -> Self {
        Self {
            left: cut.size,
            most: cut.most,
            seat: cut.seat.into(),
            paid: vec![0; rows as usize],
            gifts: 0,
            wish: 0,
        }
    }

    /// seats that no row has: so many windows may lie with the kernel
    pub(super) const fn free(&self) -> u32 {
        (self.left / self.seat) as u32
    }

    /// whether one of them is free beside `out` windows
    pub(super) const fn is_free(&self, out: u32) -> bool {
        self.left >= (out as u64 + 1) * self.seat
    }

    /// a row for a guest at the door, beside `out` windows; `Dry`: he has to wait
    pub(super) fn comes(&mut self, row: u32, price: u32, out: u32) -> Result<(), outcome::Dry> {
        let size = u64::from(price);
        let most = self.most.checked_sub(size).ok_or(outcome::Dry)?;
        if self.left < size + u64::from(out) * self.seat {
            self.wish = (WAVE * size).div_ceil(self.seat) as u32;
            return Err(outcome::Dry);
        }
        (self.most, self.wish) = (most, 0);
        self.left -= size;
        self.paid[row as usize] = price;
        Ok(())
    }

    /// so many rows may still come in by a door
    pub(crate) const fn rooms(&self, price: u32) -> usize {
        match self.most.checked_div(price as u64) {
            Some(rooms) => rooms as usize,
            None => usize::MAX,
        }
    }

    /// nobody is on the row any more
    pub(crate) fn goes(&mut self, row: u32) {
        use std::mem::take;
        let size = u64::from(take(&mut self.paid[row as usize]));
        self.left += size;
        self.most += size;
    }

    /// a seat for a row that was read, or that found one free
    pub(super) fn sits(&mut self) {
        let Some(left) = self.left.checked_sub(self.seat) else {
            use dope_sys::kernel::raw::Native;
            Native::invalid(format_args!("a row was read without a seat"))
        };
        self.left = left;
    }

    /// it comes back
    pub(super) const fn rises(&mut self) {
        self.left += self.seat;
    }

    /// the pool gives as many as it can, `most` of them
    pub(super) fn gives(&mut self, ranks: conn::Ranks<'_>, most: usize) {
        for _ in 0..most {
            if ranks.choice().gives().is_err() {
                return;
            }
            self.gifts += 1;
            self.left += self.seat;
        }
    }

    /// nobody stands: what is free beside `out` windows goes back to the pool that gave it
    pub(super) fn takes(&mut self, ranks: conn::Ranks<'_>, out: u32) {
        while self.gifts != 0 && self.is_free(out) {
            self.gifts -= 1;
            self.left -= self.seat;
            ranks.choice().takes();
        }
    }
}
