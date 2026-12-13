use std::{cell::Cell, mem};

use crate::driver::{
    schedule::{
        self,
        ready::{self, DynamicIndex, Readiness},
    },
    settings,
};
use o3::{
    alloc,
    depot::index::bitmap::{self, Side},
    mem::{Lease, quota},
};

/// Ready indices isolated into stable drain batches.
pub(in crate::driver::schedule::ready) struct Set(bitmap::Paired<Cell<Mode>>);

impl Set {
    pub(in crate::driver::schedule::ready) fn try_new(
        capacity: settings::Ready,
    ) -> Result<Self, alloc::Error> {
        Ok(Self(bitmap::Paired::try_new(
            capacity.count(),
            Cell::new(Mode::IdleA),
        )?))
    }

    pub(in crate::driver::schedule::ready) fn has_ready(&self) -> bool {
        !self.0.is_empty(Side::A) || !self.0.is_empty(Side::B)
    }

    pub(in crate::driver::schedule::ready) fn start(&self) -> Option<Side> {
        let mode = self.0.state().get();
        let active = mode.active();
        match mode {
            Mode::DrainingA | Mode::DrainingB => None,
            Mode::PausedA | Mode::PausedB if !self.0.is_empty(active.other()) => {
                Some(active.other())
            }
            _ => Some(active),
        }
    }

    pub(in crate::driver::schedule::ready) fn draining(&self, side: Side) {
        self.0.state().set(match side {
            Side::A => Mode::DrainingA,
            Side::B => Mode::DrainingB,
        });
    }

    pub(in crate::driver::schedule::ready) fn pause(&self, side: Side) {
        let pending = side.other();
        let mode = if !self.0.is_empty(side) {
            Mode::paused(side)
        } else if self.0.is_empty(pending) {
            match pending {
                Side::A => Mode::IdleA,
                Side::B => Mode::IdleB,
            }
        } else {
            Mode::paused(pending)
        };
        self.0.state().set(mode);
    }

    fn entry(&self, index: DynamicIndex) -> bitmap::Entry<'_, Cell<Mode>> {
        let Ok(entry) = self.0.try_entry(index.0) else {
            unreachable!("ready")
        };
        entry
    }

    pub(in crate::driver::schedule::ready) fn insert(&self, index: DynamicIndex) {
        self.entry(index).insert(self.0.state().get().active());
    }

    pub(in crate::driver::schedule::ready) fn remove(&self, index: DynamicIndex) -> Readiness {
        if self.entry(index).remove().is_some() {
            Readiness::Ready
        } else {
            Readiness::Idle
        }
    }

    pub(in crate::driver::schedule::ready) fn next(
        &self,
        side: Side,
        budget: &mut Lease<quota::Return<'_, schedule::Domain<'_, ready::Lane>, usize>>,
    ) -> Option<DynamicIndex> {
        let permit = budget.take()?;
        let index = self.0.take(side)?;
        permit.commit();
        Some(DynamicIndex(index))
    }
}

const _: () = {
    assert!(usize::BITS == 64);
    assert!(mem::size_of::<Set>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<Mode>() == 1);
};

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
enum Mode {
    IdleA,
    IdleB,
    DrainingB,
    DrainingA,
    PausedB,
    PausedA,
}

impl Mode {
    const fn active(self) -> Side {
        if self as u8 & 1 == 0 {
            Side::A
        } else {
            Side::B
        }
    }

    const fn paused(side: Side) -> Self {
        match side {
            Side::A => Self::PausedA,
            Side::B => Self::PausedB,
        }
    }
}
