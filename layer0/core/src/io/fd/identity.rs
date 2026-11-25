use std::{marker, mem};

use o3::base::num;

use crate::{driver::route::indices, io::fd::handles};

/// Generation-checked descriptor identity, never descriptor authority.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(C)]
pub(crate) struct Identity<'d, S = handles::PhysicalSlot> {
    slot: S,
    generation: num::Generation,
    driver: marker::PhantomData<fn(&'d ()) -> &'d ()>,
}

impl<'d> Identity<'d> {
    pub(crate) fn index(self) -> indices::SlotIndex {
        self.slot().into()
    }
}

impl<'d> Identity<'d, handles::OutboundSlot> {
    pub(crate) fn physical(self) -> Identity<'d> {
        Identity::new(self.slot.physical(), self.generation)
    }
}

impl<S> Identity<'_, S> {
    pub(super) fn new(slot: S, generation: num::Generation) -> Self {
        Self {
            slot,
            generation,
            driver: marker::PhantomData,
        }
    }

    pub(crate) fn slot(self) -> S {
        self.slot
    }

    pub(crate) fn generation(self) -> num::Generation {
        self.generation
    }
}

const _: () = {
    assert!(mem::size_of::<Identity<'static>>() == mem::size_of::<u64>());
};
