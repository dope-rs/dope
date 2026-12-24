use crate::conn::{self, purse::owner};

/// what one thing owes: one loan, however often it grew
#[derive(Debug, Default)]
pub(super) struct Debt(Option<conn::Loan>);

impl Debt {
    pub(super) const NONE: Self = Self(None);

    pub(super) const fn size(&self) -> u32 {
        match &self.0 {
            Some(loan) => loan.size(),
            None => 0,
        }
    }

    /// one of another guest, or of another kind, goes back for it
    pub(super) fn add(&mut self, more: conn::Loan) {
        match &mut self.0 {
            Some(own) => {
                if let Err(more) = own.join(more) {
                    *own = more;
                }
            }
            none => *none = Some(more),
        }
    }

    /// so much of it, for bytes that the row has just moved
    #[inline]
    pub(super) fn owe(&mut self, size: u32, owner: owner::Owner<'_>) {
        if size > self.size() {
            self.pay(size, owner);
        }
    }

    #[inline(never)]
    fn pay(&mut self, size: u32, owner::Owner { purse, row, now }: owner::Owner<'_>) {
        // again only where the old one was another guest's, and has gone back
        while self.size() < size {
            self.add(purse.earn(row, size - self.size(), now));
        }
    }

    /// no more than `size` of it
    pub(super) fn cut(&mut self, size: u32) {
        if let Some(own) = &mut self.0 {
            own.less(own.size().saturating_sub(size));
        }
    }

    pub(super) fn into(self) -> Option<conn::Loan> {
        self.0
    }
}
