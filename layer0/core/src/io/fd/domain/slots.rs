use std::{cell, mem};

use crate::{
    driver::{
        route,
        route::{indices, indices::SlotIndex},
    },
    io::fd::{
        domain::{
            Domain, Outbound,
            resident::{self, retire::Retirement},
        },
        handles, identity, states,
    },
};

pub(crate) enum Create {
    Deliver,
    Retired,
}

pub(crate) enum Close {
    Submit,
    Settled,
    Released,
}

#[must_use = "a bound socket creation completion must succeed or fail"]
#[repr(transparent)]
pub(crate) struct Creation(pub(super) handles::OutboundSlot);

impl AsRef<handles::OutboundSlot> for Creation {
    fn as_ref(&self) -> &handles::OutboundSlot {
        &self.0
    }
}

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Closures<'a>(&'a Domain);

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Index(pub(super) indices::SlotIndex);

impl From<handles::PhysicalSlot> for Index {
    fn from(slot: handles::PhysicalSlot) -> Self {
        Self(slot.into())
    }
}

impl From<&Retirement> for Index {
    fn from(token: &Retirement) -> Self {
        Self(token.index())
    }
}

#[must_use = "a standalone slot must remain owned until it is returned to its partition"]
#[repr(transparent)]
pub(crate) struct Solo<T = handles::PhysicalSlot>(pub(super) T);

impl<'a> From<&'a Domain> for Closures<'a> {
    fn from(domain: &'a Domain) -> Self {
        Self(domain)
    }
}

impl<'d> Solo<identity::Identity<'d>> {
    pub(crate) fn physical(&self) -> handles::PhysicalSlot {
        self.0.slot()
    }

    pub(crate) fn into_id(self) -> identity::Identity<'d> {
        self.0
    }

    pub(crate) fn release(self) -> (identity::Identity<'d>, Solo) {
        let identity = self.0;
        let slot = Solo(identity.slot());
        (identity, slot)
    }
}

impl Closures<'_> {
    pub(crate) fn direct(self, slot: handles::OutboundSlot) {
        self.0
            .resident
            .lifecycle(slot.into())
            .set(states::SlotState::route(
                states::Phase::CLOSING_ZERO,
                slot.owner(),
            ));
    }

    pub(crate) fn creating(self, id: identity::Identity<'_, handles::OutboundSlot>) -> Close {
        let slot = id.slot();
        let owner = slot.owner();
        let state = self.0.resident.lifecycle(slot.into());
        let phase = state.get().phase();
        if phase == states::Phase::CREATING_ONE {
            state.set(states::SlotState::route(
                states::Phase::CREATING_ZERO,
                owner,
            ));
            return Close::Settled;
        }
        Self::close(state, phase, owner)
    }

    pub(crate) fn created(self, slot: handles::OutboundSlot) -> Close {
        let owner = slot.owner();
        let state = self.0.resident.lifecycle(slot.into());
        let phase = state.get().phase();
        Self::close(state, phase, owner)
    }

    fn close(state: resident::Lifecycle<'_>, phase: states::Phase, owner: route::Id) -> Close {
        if phase == states::Phase::OPEN {
            state.set(states::SlotState::route(states::Phase::CLOSING_ONE, owner));
            return Close::Submit;
        }
        if phase == states::Phase::CLOSING_ONE {
            state.set(states::SlotState::route(states::Phase::CLOSING_ZERO, owner));
            return Close::Settled;
        }
        Close::Released
    }

    pub(crate) fn complete(self, slot: handles::PhysicalSlot) {
        let state = self.0.resident.lifecycle(slot);
        let Some(owner) = state.get().owner() else {
            return;
        };
        let outbound = handles::OutboundSlot::new(SlotIndex::from(slot), owner);
        if state.get().phase() == states::Phase::CLOSING_ZERO {
            Outbound::from(self.0).release_slot(outbound);
        } else {
            state.set(states::SlotState::route(states::Phase::CLOSED_ONE, owner));
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Creation>() == mem::size_of::<handles::OutboundSlot>());
    assert!(mem::align_of::<Creation>() == mem::align_of::<handles::OutboundSlot>());
    assert!(mem::size_of::<Closures<'_>>() == mem::size_of::<&Domain>());
    assert!(mem::size_of::<cell::Cell<Index>>() == mem::size_of::<cell::Cell<u32>>());
    assert!(mem::size_of::<Solo>() == mem::size_of::<handles::PhysicalSlot>());
    assert!(
        mem::size_of::<Solo<identity::Identity<'_>>>() == mem::size_of::<identity::Identity<'_>>()
    );
};
