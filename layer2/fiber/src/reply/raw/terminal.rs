use crate::reply::{
    self, Item,
    retain::pool::owner::Owner,
    usage::{self, amount},
};
use o3::depot::arena::linked;
use std::mem::ManuallyDrop;

type Completed<'s, 'd, D, A, E, K> =
    reply::Registered<'s, reply::raw::Arena<'d, D, A, E, K>, reply::raw::EntryTag>;

pub(in crate::reply) struct Terminal<'s, 'd, D, A: amount::Amount, E, K>(
    pub(in crate::reply) Completed<'s, 'd, D, A, E, K>,
);

impl<D, A: amount::Amount, E, K> Terminal<'_, '_, D, A, E, K> {
    pub(in crate::reply) fn owner(&self) -> &Owner {
        // SAFETY: the completed admission keeps this owner unchanged throughout the borrow.
        unsafe { &(*reply::raw::Arena::entry(&self.0)).state.owner }
    }

    pub(in crate::reply) fn view<const USAGE: bool>(
        &self,
    ) -> (usage::Usage, linked::Iter<'_, Item<D, A>>) {
        let owner = self.owner();
        let items = &self.0.source().backing.items;
        let usage = if USAGE {
            owner.sum.usage()
        } else {
            usage::Usage::ZERO
        };
        // SAFETY: the terminal keeps the borrowed owner's FIFO linked in this item arena.
        (usage, unsafe { items.fifo_iter(&owner.data) })
    }

    pub(in crate::reply) fn front(&mut self) -> Option<impl AsRef<D>> {
        let arena = self.0.source();
        let owner = unsafe { &mut (*reply::raw::Arena::entry(&self.0)).state.owner };
        let front = reply::raw::Front::new(owner, &arena.backing, *self.0.key())?;
        Some(Front(ManuallyDrop::new(front)))
    }
}

impl<D, A: amount::Amount, E, K> Drop for Terminal<'_, '_, D, A, E, K> {
    fn drop(&mut self) {
        unsafe { self.0.source().backing.resources.key(*self.0.key()) }.defer_retire();
    }
}

struct Front<'a, 's, 'd, D, A: amount::Amount>(
    ManuallyDrop<reply::raw::Front<'a, 's, 'd, D, A, false>>,
);

impl<D, A: amount::Amount> AsRef<D> for Front<'_, '_, '_, D, A> {
    fn as_ref(&self) -> &D {
        &self.0.item.get().0
    }
}

impl<D, A: amount::Amount> Drop for Front<'_, '_, '_, D, A> {
    fn drop(&mut self) {
        let front = unsafe { ManuallyDrop::take(&mut self.0) };
        let key = unsafe { front.storage.key(front.index) };
        unsafe { front.sum.discard(key, front.item) };
    }
}
