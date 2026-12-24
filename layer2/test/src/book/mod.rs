use std::{cell, collections};

pub(super) mod fate;

/// writes made by a test, and whether each may be found later
#[derive(Default)]
pub struct Book {
    fates: cell::RefCell<collections::BTreeMap<i64, crate::Fate>>,
    next: cell::Cell<i64>,
}

impl Book {
    pub fn new(from: i64) -> Self {
        Self {
            next: cell::Cell::new(from),
            ..Self::default()
        }
    }

    pub fn id(&self, fate: crate::Fate) -> i64 {
        let id = self.next.get() + 1;
        self.next.set(id);
        self.write(id, fate);
        id
    }

    pub fn write(&self, id: i64, fate: crate::Fate) {
        self.fates.borrow_mut().insert(id, fate);
    }

    pub fn found(&self, id: i64) -> Result<(), Option<crate::Fate>> {
        match self.fates.borrow_mut().remove(&id) {
            Some(crate::Fate::There | crate::Fate::Either) => Ok(()),
            fate => Err(fate),
        }
    }

    pub fn lost(&self) -> Option<i64> {
        let fates = self.fates.borrow();
        let mut fates = fates.iter();
        let (id, _fate) = fates.find(|entry| *entry.1 == crate::Fate::There)?;
        Some(*id)
    }
}
