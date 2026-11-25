use crate::conn::machine::storage::compact;
use o3::depot::{arena::slab::external, capacity, queue::links};
use std::{mem, num::NonZero};

pub(in crate::conn) struct Lease<'a, T, G: external::Generation> {
    core: &'a mut compact::raw::Core<T, G>,
    kind: compact::raw::Vacancy,
}

impl<'a, T, G: external::Generation> Lease<'a, T, G> {
    /// # Safety
    /// The kind was selected from this unchanged exclusively owned core.
    pub(in crate::conn) unsafe fn new(
        core: &'a mut compact::raw::Core<T, G>,
        kind: compact::raw::Vacancy,
    ) -> Self {
        Self { core, kind }
    }

    pub(in crate::conn) fn insert<C>(self, context: C) -> links::Index
    where
        T: From<(links::Index, C)>,
    {
        let (state, slots) = self.core.slots.parts_mut();
        // SAFETY: this lease owns one admitted vacancy in this core.
        let room = unsafe { NonZero::new_unchecked(state.available().raw()) };
        let index = match self.kind.0 {
            compact::raw::Kind::Recycled(free) => {
                let index = free.0;
                // SAFETY: the free head is in the initialized prefix and owns no T.
                let slot = unsafe { slots.get_unchecked_mut(index.get()).assume_init_mut() };
                slot.value.write(T::from((index, context)));
                state.free.pop(free, &mut slot.next);
                index
            }
            compact::raw::Kind::Virgin(next) => {
                let index = links::Index::from(next);
                // SAFETY: the reserved next slot is in the allocation, outside the live prefix.
                let storage = unsafe { slots.get_unchecked_mut(index.get()) };
                let slot = storage.write(compact::Slot {
                    generation: G::INITIAL,
                    next: compact::raw::NONE,
                    value: mem::MaybeUninit::uninit(),
                });
                slot.value.write(T::from((index, context)));
                state.advance(capacity::Count::new(next.get()));
                index
            }
        };
        state.available = capacity::Count::new(room.get() - 1);
        index
    }
}
