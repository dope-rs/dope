use o3::{base::num::Step, depot};
use o3::depot::index::Initialized;
use std::{marker, mem, num::NonZero};

use crate::conn::machine::storage::compact;
use crate::conn::machine::storage::compact::raw::Core;
use o3::alloc::array;
use o3::depot::{capacity, queue::links};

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
        let len = self.initialized().get();
        // SAFETY: replace admits the spare for this exclusive core's initialized prefix.
        unsafe { self.slots.relocate(spare, [(0, 0, len)]) };
    }

    pub(in crate::conn) fn initialized(&self) -> capacity::Count {
        self.state().initialized()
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
        if const { std::mem::needs_drop::<T>() } {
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
