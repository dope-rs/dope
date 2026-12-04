use o3::depot::index::Initialized;
use o3::{alloc, base::num::Step, depot};
use std::{marker, mem, num::NonZero};

use crate::conn::machine::storage::{self, compact};
use o3::alloc::array;
use o3::depot::{capacity, queue::links};

#[repr(transparent)]
pub(in crate::conn) struct Core<T, G: Step> {
    pub(in crate::conn::machine::storage::compact) slots:
        array::raw::Block<mem::MaybeUninit<compact::Slot<T, G>>, capacity::Count, State>,
}

pub(in crate::conn) struct State {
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

    pub(in crate::conn) const fn initialized(&self) -> capacity::Count {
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

    pub(in crate::conn) const fn state(&self) -> &State {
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

    pub(super) fn pop(&mut self, free: compact::raw::Free, word: &mut u32) {
        let compact::raw::Free(index) = free;
        // SAFETY: the retained Recycled reservation owns this free member;
        // its word is a bounded member or the same terminal member.
        let next = unsafe { links::Index::from(NonZero::new_unchecked(*word + 1)) };
        self.head = if next == index { None } else { Some(next) };
        *word = compact::raw::NONE;
    }

    pub(super) fn push(&mut self, index: links::Index) -> links::Index {
        match self.head.replace(index) {
            Some(head) => head,
            None => index,
        }
    }
}

const _: () = assert!(mem::size_of::<Linear>() == mem::size_of::<u32>());

pub(in crate::conn) struct Occupied<'a, T, G: Step, P = ()> {
    core: &'a mut Core<T, G>,
    index: links::Index,
    plane: marker::PhantomData<fn(P) -> P>,
}

impl<T, G> Core<T, G>
where
    G: Step,
{
    pub(in crate::conn) const SLOT_SIZE: usize = mem::size_of::<compact::Slot<T, G>>();

    pub(in crate::conn) fn probe(&self) -> Option<compact::raw::Vacancy> {
        if let Some(free) = self.state().free().peek() {
            return Some(compact::raw::Vacancy(compact::raw::Kind::Recycled(free)));
        }
        let index = self.state().initialized();
        if index == self.capacity() {
            return None;
        }
        Some(compact::raw::Vacancy(compact::raw::Kind::Virgin(
            NonZero::<u32>::MIN.saturating_add(index.raw()),
        )))
    }

    pub(in crate::conn) fn project<K: Into<links::Index>, P>(
        live: depot::raw::Proof<(&Self, K), Initialized<P>>,
    ) -> (G, &T) {
        let (core, key) = live.into_inner();
        let slot = unsafe { core.slot(key.into()) };
        (slot.generation, unsafe { slot.value.assume_init_ref() })
    }

    pub(in crate::conn) fn project_mut<'a, C, K: Into<links::Index>, P>(
        live: depot::raw::Proof<((&'a mut Self, C), K), Initialized<P>>,
    ) -> (Occupied<'a, T, G, P>, C) {
        let ((core, context), key) = live.into_inner();
        (
            Occupied {
                core,
                index: key.into(),
                plane: marker::PhantomData,
            },
            context,
        )
    }

    /// # Safety
    /// `spare` must cover this core's complete initialized prefix.
    pub(in crate::conn) unsafe fn replace(
        &mut self,
        spare: array::raw::Block<mem::MaybeUninit<compact::Slot<T, G>>, capacity::Count>,
    ) {
        let len = self.state().initialized().get();
        // SAFETY: replace admits the spare for this exclusive core's initialized prefix.
        unsafe { self.slots.relocate(spare, [(0, 0, len)]) };
    }

    pub(in crate::conn) fn available(&self) -> capacity::Count {
        self.state().available()
    }
}

impl<'a, T, G> Occupied<'a, T, G>
where
    G: Step,
{
    pub(in crate::conn) fn at(core: &'a mut Core<T, G>, index: u32) -> Option<Self> {
        if index >= core.state().initialized().raw() {
            return None;
        }
        let index = unsafe { links::Index::from(NonZero::new_unchecked(index + 1)) };
        let slot = unsafe { core.slot(index) };
        if slot.next != compact::raw::NONE {
            return None;
        }
        Some(Self {
            core,
            index,
            plane: marker::PhantomData,
        })
    }
}

impl<'a, T, G, P> Occupied<'a, T, G, P>
where
    G: Step,
{
    pub(in crate::conn::machine::storage::compact) fn project<Q>(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<Q>>,
    ) -> (G, &T) {
        let (entry, index) = live.into_inner();
        let live = unsafe { depot::raw::Proof::<_, Initialized<Q>>::new((&*entry.core, index)) };
        Core::project(live)
    }

    pub(in crate::conn::machine::storage::compact) fn update<Q>(
        live: depot::raw::Proof<(&mut Self, links::Index), Initialized<Q>>,
    ) -> &mut T {
        let (entry, index) = live.into_inner();
        unsafe { entry.core.slot_mut(index).value.assume_init_mut() }
    }

    pub(in crate::conn) fn index(&self) -> links::Index {
        self.index
    }

    pub(in crate::conn) fn generation(&self) -> G {
        unsafe { self.core.slot(self.index) }.generation
    }

    pub(in crate::conn) fn value(&self) -> &T {
        unsafe { self.core.slot(self.index).value.assume_init_ref() }
    }

    pub(in crate::conn) fn value_mut(&mut self) -> &mut T {
        unsafe { self.core.slot_mut(self.index).value.assume_init_mut() }
    }

    fn retire(self, next: Option<G>) {
        let slot = unsafe { self.core.slot_mut(self.index) };
        match next {
            Some(epoch) => {
                slot.generation = epoch;
                let state = self.core.state_mut();
                state.available = capacity::Count::new(state.available.raw() + 1);
                let next = state.free.push(self.index);
                unsafe { self.core.slot_mut(self.index) }.next = next.raw();
            }
            None => slot.next = self.index.raw(),
        }
    }

    pub(in crate::conn) fn discard(self) {
        if const { mem::needs_drop::<T>() } {
            drop(self.remove());
        } else {
            let next = unsafe { self.core.slot_mut(self.index) }.generation.next();
            self.retire(next);
        }
    }

    pub(in crate::conn) fn remove(self) -> T {
        let slot = unsafe { self.core.slot_mut(self.index) };
        let next = slot.generation.next();
        let value = unsafe { slot.value.assume_init_read() };
        self.retire(next);
        value
    }
}

impl<T, G> Core<T, G>
where
    G: Step,
{
    /// # Safety
    /// The consuming owner proves one resident vacancy in this exact core.
    pub(in crate::conn) unsafe fn reserve(&mut self) -> compact::raw::Lease<'_, T, G> {
        let kind = match self.state().free().peek() {
            Some(free) => compact::raw::Kind::Recycled(free),
            None => compact::raw::Kind::Virgin(
                NonZero::<u32>::MIN.saturating_add(self.state().initialized().raw()),
            ),
        };
        unsafe { compact::raw::Lease::new(self, compact::raw::Vacancy(kind)) }
    }
}
