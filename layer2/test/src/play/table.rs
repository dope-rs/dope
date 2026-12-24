use dope_sys::{
    kernel,
    ring::{self, soft},
};

pub(super) struct Table {
    pub(super) rows: soft::Reader,
    tail: u16,
}

impl Table {
    pub(super) fn new(count: ring::Depth) -> Result<Self, kernel::Error> {
        use crate::play::kept::KEPT;
        let prior =
            KEPT.with_borrow_mut(|kept| kept.tables.extract_if(.., |one| one.fits(count)).next());
        let rows = match prior {
            Some(mut rows) => {
                rows.reset();
                rows
            }
            None => soft::Reader::reserve(count)?,
        };
        Ok(Self { rows, tail: 0 })
    }

    pub(super) fn back(&mut self) -> u16 {
        let tail = self.rows.tail();
        let count = tail.wrapping_sub(self.tail);
        self.tail = tail;
        count
    }
}
