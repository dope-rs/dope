use crate::conn::purse;
use std::{fmt, rc};

/// bytes of the pool, for one guest; they go back when it is dropped
///
/// ```compile_fail,E0382
/// fn twice(loan: dope_manifold::conn::Loan) {
///     drop(loan);
///     drop(loan);
/// }
/// ```
#[must_use]
pub struct Loan {
    /// `None`: for a row that we dial, which is no stranger
    pub(super) pot: Option<rc::Rc<purse::Pot>>,
    pub(super) row: u32,
    /// which guest of the row
    pub(super) turn: u32,
    pub(super) size: u32,
    pub(super) kind: purse::Kind,
}

impl Loan {
    /// for a row that we dial
    pub(super) const fn free(size: u32) -> Self {
        Self {
            pot: None,
            row: 0,
            turn: 0,
            size,
            kind: purse::Kind::Paid,
        }
    }

    pub const fn size(&self) -> u32 {
        self.size
    }

    /// gives `size` bytes of it back
    pub fn less(&mut self, size: u32) {
        let size = size.min(self.size);
        self.size -= size;
        if let Some(pot) = &self.pot {
            pot.back((self.row, self.turn), size, self.kind);
        }
    }

    /// makes one of two that the same guest holds for the same reason; else `other` comes back
    pub fn join(&mut self, mut other: Self) -> Result<(), Self> {
        let own = |loan: &Self| (loan.row, loan.turn, loan.kind);
        let is_one = match (&self.pot, &other.pot) {
            (Some(one), Some(two)) => rc::Rc::ptr_eq(one, two) && own(self) == own(&other),
            (None, None) => true,
            _ => false,
        };
        let Some(size) = self.size.checked_add(other.size).filter(|_sum| is_one) else {
            return Err(other);
        };
        (self.size, other.size) = (size, 0);
        Ok(())
    }
}

impl Drop for Loan {
    fn drop(&mut self) {
        self.less(self.size);
    }
}

impl fmt::Debug for Loan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Loan({} for row {}, {:?})",
            self.size, self.row, self.kind
        )
    }
}

const _: () = assert!(size_of::<Loan>() == 24);
