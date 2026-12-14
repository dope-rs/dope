use std::num::NonZero;

use crate::{
    driver::route::{self, indices, table::Capacity},
    io::{
        fd::{
            domain::{Create, Creation, Domain, Index, Solo, resident},
            handles, identity,
            outbound::Error,
            states,
        },
        socket::install::slot,
    },
};
use o3::depot::{arena::slab::Vacancy, array};

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Outbound<'a>(&'a Domain);

impl<'a> From<&'a Domain> for Outbound<'a> {
    fn from(domain: &'a Domain) -> Self {
        Self(domain)
    }
}

impl Outbound<'_> {
    pub(crate) fn creation(&self, owner: route::Id, local: indices::SlotIndex) -> Option<Creation> {
        self.slot(owner, local).map(Creation)
    }

    pub(crate) fn begin_create(&self, slot: handles::OutboundSlot) {
        self.0
            .resident
            .lifecycle(slot.into())
            .set(states::SlotState::route(
                states::Phase::CREATING_ONE,
                slot.owner(),
            ));
    }

    pub(crate) fn created(&self, creation: Creation) -> Create {
        let slot = creation.0;
        let owner = slot.owner();
        let physical = slot.into();
        let state = self.0.resident.lifecycle(physical);
        if state.get().phase() == states::Phase::CREATING_ONE {
            state.set(states::SlotState::route(states::Phase::OPEN, owner));
            Create::Deliver
        } else {
            state.set(states::SlotState::route(states::Phase::CLOSING_ZERO, owner));
            self.0.resident.enqueue(physical);
            Create::Retired
        }
    }
}

impl Outbound<'_> {
    pub(in crate::io::fd) fn release_slot(&self, slot: handles::OutboundSlot) {
        self.release(self.0.resident.lifecycle(slot.into()), slot.owner());
    }

    pub(in crate::io::fd::domain) fn complete(
        &self,
        state: resident::Lifecycle<'_>,
        owner: route::Id,
    ) {
        if state.get().phase() == states::Phase::CLOSING_ZERO {
            self.release(state, owner);
        } else {
            state.set(states::SlotState::route(states::Phase::CLOSED_ONE, owner));
        }
    }

    fn release(&self, state: resident::Lifecycle<'_>, owner: route::Id) {
        state.set(states::SlotState::route(states::Phase::MAPPED, owner));
        if let Some(left) = self.0.retiring[owner.raw() as usize].get() {
            self.settle(owner, left.get() - 1);
        }
    }

    pub(crate) fn slot(
        &self,
        owner: route::Id,
        local: indices::SlotIndex,
    ) -> Option<handles::OutboundSlot> {
        let index = self.0.outbound.get(owner.raw(), local.raw())?;
        Some(handles::OutboundSlot::new(index.0, owner))
    }
}

/// Access always selects the partition and resident state of the same Domain.
/// No prefix snapshot, lease, or unfinished transition can escape this module.
impl<'a> Outbound<'a> {
    /// Admits one mapping entry before extending the allocated prefix.
    pub(crate) fn try_reserve(self) -> Result<Solo<identity::Identity<'a>>, slot::Error> {
        let Some(index) = self.0.outbound.reserve() else {
            return Err(if self.has_retiring() {
                slot::Error::Retiring { available: 0 }
            } else {
                slot::Error::Capacity { available: 0 }
            });
        };
        let physical = handles::PhysicalSlot::from_index(index.0);
        let version = self
            .0
            .resident
            .rows
            .at(index)
            .install(states::SlotState::STANDALONE);
        Ok(Solo(identity::Identity::new(physical, version)))
    }

    /// Consumes one still-counted admission from this driver's retained owner.
    pub(crate) fn release_one(&self, released: Solo) {
        self.restore(released.0.into(), self.0.resident.lifecycle(released.0));
    }

    pub(in crate::io::fd::domain) fn restore(&self, index: Index, state: resident::Lifecycle<'_>) {
        let Ok(()) = self.0.outbound.try_restore(index) else {
            unreachable!("retire")
        };
        state.set(states::SlotState::FREE);
    }

    /// Admits a disjoint nonempty interval and both bounded prefix successors.
    pub(in crate::io::fd) fn try_assign(
        self,
        owner: route::Id,
        count: Capacity,
    ) -> Result<(), Error> {
        let Some(len) = count.span() else {
            return Err(Error::Empty);
        };
        let rows = match self.0.outbound.try_insert(owner.raw(), len) {
            Ok(rows) => rows,
            Err(array::raw::GroupError::Occupied) => return Err(Error::Occupied),
            Err(array::raw::GroupError::Capacity { available: avail }) => {
                let need = len.get() as usize;
                let avail = avail as usize;
                return Err(if self.has_retiring() {
                    Error::Retiring {
                        requested: need,
                        available: avail,
                    }
                } else {
                    Error::Capacity {
                        requested: need,
                        available: avail,
                    }
                });
            }
        };
        for index in rows {
            self.0
                .resident
                .mapped(index)
                .set(states::SlotState::route(states::Phase::MAPPED, owner));
        }
        Ok(())
    }

    pub(crate) fn acquire(
        &self,
        owner: route::Id,
        local: indices::SlotIndex,
    ) -> Result<identity::Identity<'a, handles::OutboundSlot>, Vacancy> {
        if self.0.retiring[owner.raw() as usize].get().is_some() {
            return Err(Vacancy::Full);
        }
        let index = self
            .0
            .outbound
            .get(owner.raw(), local.raw())
            .ok_or(Vacancy::Full)?;
        let entry = self.0.resident.rows.at(index);
        if entry.is_exhausted() {
            return Err(Vacancy::NoIdentity);
        }
        if !entry
            .lifecycle()
            .get()
            .is_state(states::Phase::MAPPED, owner)
        {
            return Err(Vacancy::Full);
        }
        let version = entry.install(states::SlotState::route(states::Phase::UNOPENED_ONE, owner));
        Ok(identity::Identity::new(
            handles::OutboundSlot::new(index.0, owner),
            version,
        ))
    }

    pub(crate) fn retire(&self, owner: route::Id) {
        if let Some(rows) = self.0.outbound.entries(owner.raw()) {
            let left = rows
                .filter(|&index| {
                    let state = self.0.resident.mapped(index);
                    !state.get().is_state(states::Phase::MAPPED, owner)
                })
                .count();
            self.settle(owner, left as u32);
        }
    }

    fn settle(&self, owner: route::Id, left: u32) {
        self.0.retiring[owner.raw() as usize].set(NonZero::new(left));
        if left == 0 {
            let Some(rows) = self.0.outbound.remove(owner.raw()) else {
                unreachable!("route")
            };
            for index in rows {
                let state = self.0.resident.mapped(index);
                if state.is_exhausted() {
                    state.set(states::SlotState::STANDALONE);
                } else {
                    self.restore(index, state);
                }
            }
        }
    }

    #[cold]
    fn has_retiring(&self) -> bool {
        let (mapped, solo) = self.0.outbound.counts();
        mapped != 0 && self.0.retiring.iter().any(|left| left.get().is_some())
            || solo != 0 && self.0.resident.rows.has_retiring(self.0.accept)
    }
}
