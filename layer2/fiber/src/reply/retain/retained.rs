//! Clone-aware retained reply values.

use std::ptr;

use o3::{depot::arena::linked::slots, mem::slot};

use crate::reply::{retain, slot::Item, usage::Footprint};

/// A value detached from its reply slot without releasing its resources.
pub struct Retained<'arena, 'region, T> {
    pub(super) value: T,
    pub(super) held: retain::Held<'arena, 'region>,
}

impl<'arena, 'region, T> Retained<'arena, 'region, T> {
    pub const fn new(value: T, held: retain::Held<'arena, 'region>) -> Self {
        Self { value, held }
    }

    pub fn value(&self) -> &T {
        &self.value
    }

    pub fn into_parts(self) -> (T, retain::Held<'arena, 'region>) {
        (self.value, self.held)
    }

    pub(in crate::reply) fn move_from<'out>(
        mut place: slot::Vacant<'out, Self>,
        item: slots::Live<Item<T>, slots::Borrow<'_, Item<T>, false>>,
        held: retain::Held<'arena, 'region>,
    ) -> slot::Occupied<'out, Self>
    where
        T: Footprint,
    {
        let target = place.get_mut().as_mut_ptr();
        // SAFETY: this exclusive vacant destination has disjoint value and held fields.
        // The live source is a distinct slot and take_into initializes value before recycling.
        unsafe {
            ptr::addr_of_mut!((*target).held).write(held);
            let value = &mut *ptr::addr_of_mut!((*target).value).cast::<std::mem::MaybeUninit<T>>();
            item.take_into(value);
        }
        // SAFETY: both destination fields now have their sole initialized owners.
        unsafe { place.assume_init() }
    }
}
