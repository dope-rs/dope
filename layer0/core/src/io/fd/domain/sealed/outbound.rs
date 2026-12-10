use crate::{
    driver::route::{self, indices, table::Capacity},
    io::{
        fd::{
            domain::{
                Create, Creation, Domain, Index, Solo,
                sealed::{Lease, Prefix, State},
            },
            handles, identity,
            outbound::Error,
            states,
        },
        socket::install::slot,
    },
};
use o3::depot::arena::slab::Vacancy;
use std::{num::NonZero, ptr};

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
        let owner = slot.owner();
        self.0
            .resident
            .lifecycle(slot.into())
            .set(states::SlotState::route(states::Phase::MAPPED, owner));
        let cell = &self.0.outbound.routes[owner.raw() as usize];
        if let Some(mut lease) = cell.get()
            && let State::Retired(left) = lease.state
        {
            if let Some(left) = NonZero::new(left.get() - 1) {
                lease.state = State::Retired(left);
                cell.set(Some(lease));
            } else {
                self.reclaim(owner, lease);
            }
        }
    }

    pub(crate) fn slot(
        &self,
        owner: route::Id,
        local: indices::SlotIndex,
    ) -> Option<handles::OutboundSlot> {
        let table = &self.0.outbound;
        let index = table.get::<false>(owner, local)?;
        Some(handles::OutboundSlot::new(index.0, owner))
    }
}

/// Access always selects the partition and resident state of the same Domain.
/// No prefix snapshot, lease, or unfinished transition can escape this module.
impl<'a> Outbound<'a> {
    /// Admits one mapping entry before extending the allocated prefix.
    pub(crate) fn try_reserve(self) -> Result<Solo<identity::Identity<'a>>, slot::Error> {
        let table = &self.0.outbound;
        let mut prefix = table.mapping.state().get();
        let Some(entry) = table.mapping.get(prefix.allocated as usize) else {
            return Err(if self.has_retiring(prefix) {
                slot::Error::Retiring { available: 0 }
            } else {
                slot::Error::Capacity { available: 0 }
            });
        };
        let index = entry.get();
        prefix.allocated += 1;
        table.mapping.state().set(prefix);
        let physical = handles::PhysicalSlot::from_index(index.0);
        let version = self.0.resident.claim(index, states::SlotState::STANDALONE);
        Ok(Solo(identity::Identity::new(physical, version)))
    }

    /// Consumes one still-counted admission from this driver's retained owner.
    pub(crate) fn release_one(&self, released: Solo) {
        let table = &self.0.outbound;
        let mut prefix = table.mapping.state().get();
        prefix.allocated -= 1;
        // SAFETY: the consumed admission belongs to this Domain's allocated
        // prefix, so its final position is inside the immutable mapping extent.
        let entry = unsafe { table.mapping.get_unchecked(prefix.allocated as usize) };
        entry.set(Index(released.0.into()));
        table.mapping.state().set(prefix);
        self.0
            .resident
            .lifecycle(released.0)
            .set(states::SlotState::FREE);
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
        let table = &self.0.outbound;
        let route = &table.routes[owner.raw() as usize];
        if route.get().is_some() {
            return Err(Error::Occupied);
        }
        let prefix = table.mapping.state().get();
        let avail = table.capacity().raw() - prefix.allocated;
        if len.get() > avail {
            return Err(if self.has_retiring(prefix) {
                Error::Retiring {
                    requested: len.get() as usize,
                    available: avail as usize,
                }
            } else {
                Error::Capacity {
                    requested: len.get() as usize,
                    available: avail as usize,
                }
            });
        }
        let lease = Lease {
            start: prefix.mapped,
            len,
            state: State::Live,
        };
        let next = Prefix {
            mapped: prefix.mapped + len.get(),
            allocated: prefix.allocated + len.get(),
        };
        if prefix.mapped != prefix.allocated {
            let mapping = table.mapping.as_ptr();
            // SAFETY: both intervals fit the admitted allocation. Only their Cell contents
            // move, and the intervening standalone slots own their indices independently.
            unsafe {
                ptr::copy(
                    mapping.add(prefix.allocated as usize),
                    mapping.cast_mut().add(prefix.mapped as usize),
                    len.get() as usize,
                );
            }
        }
        for entry in table.span(lease.start, next.mapped) {
            self.0
                .resident
                .mapped(entry.get())
                .set(states::SlotState::route(states::Phase::MAPPED, owner));
        }
        route.set(Some(lease));
        table.mapping.state().set(next);
        Ok(())
    }

    pub(crate) fn acquire(
        &self,
        owner: route::Id,
        local: indices::SlotIndex,
    ) -> Result<identity::Identity<'a, handles::OutboundSlot>, Vacancy> {
        let table = &self.0.outbound;
        let index = table.get::<true>(owner, local).ok_or(Vacancy::Full)?;
        let state = self.0.resident.mapped(index);
        if state.is_exhausted() {
            return Err(Vacancy::IdentityExhausted);
        }
        if !state.get().is_state(states::Phase::MAPPED, owner) {
            return Err(Vacancy::Full);
        }
        let version = self.0.resident.claim(
            index,
            states::SlotState::route(states::Phase::UNOPENED_ONE, owner),
        );
        Ok(identity::Identity::new(
            handles::OutboundSlot::new(index.0, owner),
            version,
        ))
    }

    pub(crate) fn retire(&self, owner: route::Id) {
        let table = &self.0.outbound;
        let cell = &table.routes[owner.raw() as usize];
        let Some(mut lease) = cell.get() else {
            return;
        };
        let slots = lease.range();
        let left = table
            .span(slots.start, slots.end)
            .iter()
            .filter(|entry| {
                let state = self.0.resident.mapped(entry.get());
                !state.get().is_state(states::Phase::MAPPED, owner)
            })
            .count();
        if let Some(left) = NonZero::new(left as u32) {
            lease.state = State::Retired(left);
            cell.set(Some(lease));
        } else {
            self.reclaim(owner, lease);
        }
    }

    #[cold]
    fn has_retiring(&self, prefix: Prefix) -> bool {
        prefix.mapped != 0
            && self.0.outbound.routes.iter().any(|route| {
                route
                    .get()
                    .is_some_and(|lease| matches!(lease.state, State::Retired(_)))
            })
            || prefix.mapped < prefix.allocated && self.0.resident.rows.has_retiring(self.0.accept)
    }

    /// Removes a retired interval; backward compaction preserves unread entries.
    /// Exhausted slots retain anonymous allocations; only reusable slots enter the free suffix.
    fn reclaim(&self, owner: route::Id, removed: Lease) {
        let table = &self.0.outbound;
        let cell = &table.routes[owner.raw() as usize];
        let slots = removed.range();
        let prefix = table.mapping.state().get();
        let mut next = Prefix {
            mapped: prefix.mapped - removed.len.get(),
            allocated: prefix.allocated,
        };
        table.rotate(slots.start, slots.end, prefix.mapped);
        let released = table.span(next.mapped, prefix.mapped);
        let reusable = released.iter().rev().filter_map(|entry| {
            let index = entry.get();
            let state = self.0.resident.mapped(index);
            if state.is_exhausted() {
                state.set(states::SlotState::STANDALONE);
                None
            } else {
                state.set(states::SlotState::FREE);
                Some(index)
            }
        });
        let suffix = table.span(prefix.allocated - removed.len.get(), prefix.allocated);
        for (entry, index) in suffix.iter().rev().zip(reusable) {
            entry.set(index);
            next.allocated -= 1;
        }
        let tail = table.span(next.allocated, prefix.allocated);
        let (first, last) = tail.split_at(tail.len() / 2);
        for (left, right) in first.iter().zip(last.iter().rev()) {
            left.swap(right);
        }
        for cell in &table.routes {
            if let Some(mut lease) = cell.get()
                && lease.start > removed.start
            {
                lease.start -= removed.len.get();
                cell.set(Some(lease));
            }
        }
        cell.set(None);
        table.mapping.state().set(next);
    }
}
