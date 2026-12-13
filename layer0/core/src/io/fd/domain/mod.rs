use std::{cell, num::NonZero};

use o3::{
    alloc,
    base::{marker::ThreadBound, num},
    depot::{array, capacity::Count},
};
use resident::retire::Release;
pub(crate) use sealed::outbound::Outbound;
use slots::Index;
pub(crate) use slots::{Close, Closures, Create, Creation, Solo};

use crate::{
    driver::{
        route,
        route::{indices, indices::SlotIndex, table},
        settings,
    },
    io::fd::{handles, identity},
};

mod sealed;
mod slots;

mod resident;
pub(crate) mod retire;

pub(crate) struct Domain {
    pub(in crate::io::fd) resident: resident::Store,
    accept: table::Capacity,
    closed: cell::Cell<retire::Completed>,
    outbound: array::raw::Groups<Index>,
    retiring: [cell::Cell<Option<NonZero<u32>>>; route::CAPACITY],
}

impl TryFrom<settings::FileSlots> for Domain {
    type Error = alloc::Error;

    fn try_from(layout: settings::FileSlots) -> Result<Self, Self::Error> {
        Ok(Self {
            resident: resident::Store::try_new(layout.capacity())?,
            accept: layout.accept(),
            closed: cell::Cell::new(retire::Completed::EMPTY),
            outbound: array::raw::Groups::new(sealed::mapping(layout)?),
            retiring: [const { cell::Cell::new(None) }; route::CAPACITY],
        })
    }
}

impl Domain {
    pub(crate) const fn retire(&self) -> retire::View<'_> {
        retire::View {
            domain: self,
            thread: ThreadBound::NEW,
        }
    }

    pub(crate) fn claim<'d>(
        &'d self,
        slot: handles::PhysicalSlot,
    ) -> Option<identity::Identity<'d>> {
        let version = self.resident.try_claim(SlotIndex::from(slot))?;
        Some(identity::Identity::new(slot, version))
    }

    pub(crate) fn release(&self, id: identity::Identity<'_>) {
        Release::new(&self.resident, id).cancel();
    }

    pub(crate) fn set_target(&self, id: identity::Identity<'_>, target: route::Token) {
        self.resident
            .set_target(id.index(), id.generation(), target);
    }

    pub(crate) fn target_at(&self, index: indices::SlotIndex) -> Option<route::Token> {
        self.resident.target_at(index)
    }

    pub(crate) fn can_activate(&self, index: indices::SlotIndex, version: num::Generation) -> bool {
        self.resident.can_activate(index, version)
    }

    pub(crate) const fn outbound_cap(&self) -> Count {
        self.outbound.capacity()
    }

    pub(crate) const fn accept_cap(&self) -> table::Capacity {
        self.accept
    }
}
