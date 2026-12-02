//! Clone-aware retained reply values.

use std::ptr;

use o3::{depot::arena::linked, mem::slot};

use crate::reply::retain::{Held, Node};
use crate::reply::{Item, layout::Layout, usage};

/// A value detached from its reply slot without releasing its resources.
pub struct Retained<'arena, 'region, T> {
    pub(super) value: T,
    pub(super) held: Held<'arena, 'region>,
}

impl<'arena, 'region, T> Retained<'arena, 'region, T> {
    pub const fn new(value: T, held: Held<'arena, 'region>) -> Self {
        Self { value, held }
    }

    pub fn value(&self) -> &T {
        &self.value
    }

    pub fn into_parts(self) -> (T, Held<'arena, 'region>) {
        (self.value, self.held)
    }
}

pub trait Output<'out, 'arena, 'region, D, A: usage::amount::Amount> {
    type Place;
    type Value;

    fn store(
        place: Self::Place,
        item: linked::raw::Live<Item<D, A>, linked::raw::Borrow<'arena, Item<D, A>, false>>,
        held: Held<'arena, 'region>,
    ) -> Self::Value;
}

impl<'out, 'arena: 'out, 'region: 'arena, D: 'out, A: usage::amount::Amount>
    Output<'out, 'arena, 'region, D, A> for Layout<false>
{
    type Place = slot::raw::Vacant<'out, Retained<'arena, 'region, D>>;
    type Value = slot::Occupied<'out, Retained<'arena, 'region, D>>;

    fn store(
        mut place: Self::Place,
        item: linked::raw::Live<Item<D, A>, linked::raw::Borrow<'arena, Item<D, A>, false>>,
        held: Held<'arena, 'region>,
    ) -> Self::Value {
        let target = place.get_mut().as_mut_ptr();
        // SAFETY: this exclusive vacant destination has disjoint value and held fields.
        // The live source is a distinct slot and take_into initializes value before recycling.
        unsafe {
            ptr::addr_of_mut!((*target).held).write(held);
            let value = &mut *ptr::addr_of_mut!((*target).value).cast::<std::mem::MaybeUninit<D>>();
            item.take_into(value);
        }
        // SAFETY: both destination fields now have their sole initialized owners.
        unsafe { place.assume_init() }
    }
}

impl<'out, 'arena, 'region: 'arena, D, A> Output<'out, 'arena, 'region, D, A> for Layout<true>
where
    D: 'arena,
    A: usage::ValueAmount,
{
    type Place = ();
    type Value = Node<'arena, 'region, D, A, Held<'arena, 'region>>;

    fn store(
        _: (),
        value: linked::raw::Live<Item<D, A>, linked::raw::Borrow<'arena, Item<D, A>, false>>,
        held: Held<'arena, 'region>,
    ) -> Self::Value {
        Node {
            value,
            _claim: held,
            _region: std::marker::PhantomData,
        }
    }
}
