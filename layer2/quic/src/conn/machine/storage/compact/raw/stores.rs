use o3::{alloc, base::num::Step};
use std::{mem, num::NonZero};

use crate::conn::machine::storage::{self, compact};
use o3::alloc::array;
use o3::depot::{capacity, queue::links};

#[repr(transparent)]
pub(in crate::conn) struct Core<T, G: Step> {
    pub(in crate::conn::machine::storage::compact) slots:
        array::raw::Block<mem::MaybeUninit<compact::Slot<T, G>>, capacity::Count, State>,
}

pub(in crate::conn::machine::storage::compact) struct State {
    pub(in crate::conn::machine::storage::compact) free: Linear,
    initialized: capacity::Count,
    pub(in crate::conn::machine::storage::compact) available: capacity::Count,
}

impl State {
    fn new(room: capacity::Count) -> Self {
        Self {
            free: Linear::default(),
            initialized: capacity::Count::EMPTY,
            available: room,
        }
    }

    pub(super) const fn initialized(&self) -> capacity::Count {
        self.initialized
    }

    pub(super) fn advance(&mut self, next: capacity::Count) {
        self.initialized = next;
    }

    pub(super) const fn available(&self) -> capacity::Count {
        self.available
    }

    pub(super) fn free(&self) -> &Linear {
        &self.free
    }
}

impl<T, G> Core<T, G>
where
    G: Step,
{
    pub(in crate::conn) fn empty(room: capacity::Count) -> Self {
        Self {
            slots: array::raw::Block::empty(alloc::raw::Empty::EMPTY, State::new(room)),
        }
    }

    pub(in crate::conn) fn try_new(cap: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: array::raw::Block::try_new(cap, State::new(cap))?,
        })
    }

    pub(in crate::conn) fn capacity(&self) -> capacity::Count {
        *self.slots.extent()
    }

    /// # Safety
    /// limit is this unchanged core's original logical capacity.
    pub(in crate::conn) unsafe fn try_grow(
        &self,
        added: capacity::Count,
        limit: capacity::Count,
    ) -> Result<
        Option<array::raw::Block<mem::MaybeUninit<compact::Slot<T, G>>, capacity::Count>>,
        capacity::Reason,
    > {
        let resident = self.capacity();
        let used = limit.raw() - self.available().raw();
        let total = used
            .checked_add(added.raw())
            .map(capacity::Count::new)
            .ok_or(capacity::Reason::Full)?;
        if total <= resident {
            return Ok(None);
        }
        let plan = storage::Plan::geometric(resident.get(), total.get(), limit.get())
            .ok_or(capacity::Reason::Full)?;
        Ok(Some(
            array::raw::Block::try_new(capacity::Count::new(plan.capacity().get()), ())
                .map_err(capacity::Reason::Allocation)?,
        ))
    }

    pub(in crate::conn) fn get(&self, index: u32, epoch: G) -> Option<&T> {
        let slot = slot(self, index)?;
        if slot.next != compact::raw::NONE || slot.generation != epoch {
            return None;
        }
        Some(unsafe { slot.value.assume_init_ref() })
    }

    pub(in crate::conn) fn entry_at(&self, index: u32) -> Option<(G, &T)> {
        let slot = slot(self, index)?;
        if slot.next != compact::raw::NONE {
            return None;
        }
        Some((slot.generation, unsafe { slot.value.assume_init_ref() }))
    }

    pub(super) const fn state(&self) -> &State {
        self.slots.state()
    }

    pub(in crate::conn::machine::storage::compact) fn state_mut(&mut self) -> &mut State {
        self.slots.state_mut()
    }

    pub(in crate::conn::machine::storage::compact) unsafe fn slot(
        &self,
        index: links::Index,
    ) -> &compact::Slot<T, G> {
        unsafe { (&*self.slots.as_ptr().add(index.get())).assume_init_ref() }
    }

    pub(in crate::conn::machine::storage::compact) unsafe fn slot_mut(
        &mut self,
        index: links::Index,
    ) -> &mut compact::Slot<T, G> {
        unsafe { (&mut *self.slots.as_mut_ptr().add(index.get())).assume_init_mut() }
    }
}

fn slot<T, G>(store: &Core<T, G>, index: u32) -> Option<&compact::Slot<T, G>>
where
    G: Step,
{
    (index < store.state().initialized().raw())
        .then(|| unsafe { store.slot(links::Index::from(NonZero::new_unchecked(index + 1))) })
}

impl<T, G> Drop for Core<T, G>
where
    G: Step,
{
    fn drop(&mut self) {
        for index in 0..self.state().initialized().raw() {
            // SAFETY: this iteration stays in the initialized prefix.
            let index = unsafe { links::Index::from(NonZero::new_unchecked(index + 1)) };
            if unsafe { self.slot(index) }.next == compact::raw::NONE {
                unsafe { self.slot_mut(index).value.assume_init_drop() };
            }
        }
    }
}

#[derive(Default)]
pub(in crate::conn) struct Linear {
    head: Option<links::Index>,
}

impl Linear {
    pub(super) fn peek(&self) -> Option<compact::raw::Free> {
        self.head.map(compact::raw::Free)
    }

    pub(super) fn pop(&mut self, free: compact::raw::Free, successor: &mut u32) {
        let compact::raw::Free(index) = free;
        // SAFETY: the retained Recycled reservation owns this free member;
        // its successor is a bounded member or the same terminal member.
        let next = unsafe { links::Index::from(NonZero::new_unchecked(*successor + 1)) };
        self.head = if next == index { None } else { Some(next) };
        *successor = compact::raw::NONE;
    }

    pub(super) fn push(&mut self, index: links::Index) -> links::Index {
        match self.head.replace(index) {
            Some(head) => head,
            None => index,
        }
    }
}

const _: () = assert!(mem::size_of::<Linear>() == mem::size_of::<u32>());
