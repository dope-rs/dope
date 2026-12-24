use crate::{
    ask::{self, table::slots},
    mutex,
};
use dope_manifold::{desk, keep};

pub trait Places {
    const COUNT: u32 = <Self::Slots as slots::Slots>::COUNT as u32;
    type Slots: slots::Slots;
}

impl Places for () {
    type Slots = ();
}

impl<U: desk::Pool, I, const J: usize> Places for [ask::Place<'_, U, I>; J] {
    type Slots = slots::Slot;
}

impl<T, I> Places for keep::Plain<mutex::Place<'_, T, I>> {
    type Slots = slots::Slot;
}

impl<A: Places, B: Places> Places for (A, B) {
    type Slots = slots::Pair<A::Slots, B::Slots>;
}
