use crate::reply::{Item, retain::Held, usage::amount};
use o3::{depot::arena::linked, mem::slot};
use std::{mem::MaybeUninit, ptr};

/// A value detached from its reply slot without releasing its resources.
pub struct Retained<'arena, 'region, T> {
    pub(super) value: T,
    pub(super) held: Held<'arena, 'region>,
}

impl<'arena, 'region, T> Retained<'arena, 'region, T> {
    pub(in crate::reply) fn place<'out, A: amount::Amount>(
        mut place: slot::Vacant<'out, Self>,
        item: linked::raw::Live<Item<T, A>, linked::raw::Borrow<'arena, Item<T, A>, false>>,
        held: Held<'arena, 'region>,
    ) -> slot::Occupied<'out, Self> {
        let target = place.get_mut().as_mut_ptr();
        // SAFETY: this vacant destination is disjoint from the live source.
        unsafe {
            ptr::addr_of_mut!((*target).held).write(held);
            item.take_into(&mut *ptr::addr_of_mut!((*target).value).cast::<MaybeUninit<T>>());
            slot::raw::Init::assume_init(place)
        }
    }

    pub fn value(&self) -> &T {
        &self.value
    }

    pub fn into_parts(self) -> (T, Held<'arena, 'region>) {
        (self.value, self.held)
    }
}
