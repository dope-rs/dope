use std::{cell, mem};

#[derive(Clone, Copy)]
enum LifeState {
    Vacant,
    Active,
    Retired,
    Queued,
}

#[repr(transparent)]
pub(super) struct Life(cell::Cell<LifeState>);

impl Life {
    pub(in crate::reply::retain::pool) const fn new() -> Self {
        Self(cell::Cell::new(LifeState::Vacant))
    }

    pub(in crate::reply::retain::pool) fn activate(&self) {
        if let LifeState::Vacant = self.0.get() {
            self.0.set(LifeState::Active);
        }
    }

    pub(in crate::reply::retain::pool) fn retire(&self, retained: bool) {
        match self.0.get() {
            LifeState::Vacant | LifeState::Queued => {}
            LifeState::Active | LifeState::Retired => {
                self.0.set(if retained {
                    LifeState::Retired
                } else {
                    LifeState::Vacant
                });
            }
        }
    }

    pub(in crate::reply::retain::pool) fn is_vacant(&self) -> bool {
        matches!(self.0.get(), LifeState::Vacant)
    }

    pub(super) fn queue(&self) -> bool {
        let LifeState::Retired = self.0.get() else {
            return false;
        };
        self.0.set(LifeState::Queued);
        true
    }

    pub(in crate::reply::retain::pool) fn settle(&self) {
        self.0.set(LifeState::Vacant);
    }
}

const _: [(); mem::size_of::<Life>()] = [(); mem::size_of::<u8>()];
