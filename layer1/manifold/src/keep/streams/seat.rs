use crate::{conn, io, keep};
use o3::proof::outcome;

/// a reserved place for a stream
#[must_use]
pub struct Seat(pub(super) u8);

/// the first places of a connection, as many as are paid: one by its row, the others by one loan
pub(super) struct Paid {
    count: u32,
    loan: Option<conn::Loan>,
}

impl Paid {
    pub(super) const FIRST: Self = Self {
        count: 1,
        loan: None,
    };

    /// the first free one of `count` places, each of `size` bytes
    #[inline(always)]
    pub(super) fn seat(
        &mut self,
        open: u128,
        (count, size): (usize, usize),
        seen: &io::Seen<'_, '_>,
    ) -> Option<Seat> {
        let at = open.trailing_ones();
        if at >= self.count {
            self.more(count as u32, size, seen).ok()?;
        }
        Some(Seat(at as u8))
    }

    /// gives back all but the first
    #[inline(always)]
    pub(super) fn rest(&mut self) {
        if self.count != 1 {
            *self = Self::FIRST;
        }
    }

    /// twice as many places
    #[cold]
    fn more(
        &mut self,
        count: u32,
        size: usize,
        seen: &io::Seen<'_, '_>,
    ) -> Result<(), outcome::Dry> {
        let more = self.count.min(count - self.count);
        if more == 0 {
            return Err(outcome::Dry);
        }
        let loan = seen.lend(more * size as u32).ok_or(outcome::Dry)?;
        match &mut self.loan {
            Some(own) => own.join(loan).map_err(|_other| outcome::Dry)?,
            none => *none = Some(loan),
        }
        self.count += more;
        Ok(())
    }
}

impl keep::Seat {
    /// the bell of the stream within its row
    pub(super) const fn part(&self, base: u32) -> u32 {
        1 + base + self.0 as u32
    }
}
