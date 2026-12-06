use std::mem;

use crate::conn::machine::storage;
use o3::{alloc::array, depot::capacity::Reason};

use crate::conn::output::journals::stack;

#[must_use]
pub(in crate::conn::output::journals) struct Growth<
    'a,
    T: Copy,
    Tag,
    S = Option<array::raw::Block<mem::MaybeUninit<stack::raw::Node<T>>, stack::raw::Extent>>,
> {
    pub(super) slab: &'a mut stack::raw::Slab<T, Tag>,
    pub(super) backing: S,
}

impl<'a, T: Copy, Tag> Growth<'a, T, Tag, Option<storage::Plan>> {
    pub(in crate::conn::output::journals) fn try_alloc(self) -> Result<Growth<'a, T, Tag>, Reason> {
        let backing = match self.backing {
            Some(plan) => Some(
                array::raw::Block::try_new(stack::raw::Extent(plan.capacity().get() as u16), ())
                    .map_err(Reason::Allocation)?,
            ),
            None => None,
        };
        Ok(Growth {
            slab: self.slab,
            backing,
        })
    }
}

impl<T: Copy, Tag> Growth<'_, T, Tag> {
    pub(in crate::conn::output::journals) fn commit(self) {
        let Self { slab, backing } = self;
        if let Some(spare) = backing {
            let len = usize::from(slab.block.extent().0);
            // SAFETY: The plan retains this slab and admits a larger backing with identical node positions.
            unsafe { slab.block.relocate(spare, [(0, 0, len)]) };
        }
    }
}

const _: () = assert!(size_of::<Growth<'_, (), ()>>() == 24);
