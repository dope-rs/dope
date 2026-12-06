use crate::reply::{self, Item, retain::pool, usage::amount};
use o3::depot::{self, arena::linked, index::Initialized};

type Completed<'s, 'd, D, A, E, K> =
    reply::Registered<'s, reply::raw::Arena<'d, D, A, E, K>, reply::raw::EntryTag>;

pub(in crate::reply) struct Terminal<'s, 'd, D, A: amount::Amount, E, K>(
    pub(in crate::reply) Completed<'s, 'd, D, A, E, K>,
);

impl<D, A: amount::Amount, E, K> Terminal<'_, '_, D, A, E, K> {
    pub(in crate::reply) fn owner(&self) -> &pool::Owner {
        // SAFETY: the completed admission keeps this owner unchanged throughout the borrow.
        unsafe { &(*reply::raw::Arena::entry(&self.0)).state.owner }
    }

    pub(in crate::reply) fn iter(&self) -> linked::Iter<'_, Item<D, A>> {
        let items = &self.0.source().backing.items;
        // SAFETY: the terminal keeps the borrowed owner's FIFO linked in this item arena.
        unsafe { items.fifo_iter(&self.owner().data) }
    }

    pub(in crate::reply) fn front(&mut self) -> Option<impl AsRef<D>> {
        let head = self.owner().data.head()?;
        Some(Front {
            live: &mut self.0,
            head,
        })
    }
}

impl<D, A: amount::Amount, E, K> Drop for Terminal<'_, '_, D, A, E, K> {
    fn drop(&mut self) {
        unsafe { self.0.source().backing.resources.key(*self.0.key()) }.defer_retire();
    }
}

struct Front<'a, 's, 'd, D, A: amount::Amount, E, K> {
    live: &'a mut Completed<'s, 'd, D, A, E, K>,
    head: linked::raw::Index,
}

impl<D, A: amount::Amount, E, K> AsRef<D> for Front<'_, '_, '_, D, A, E, K> {
    fn as_ref(&self) -> &D {
        let items = &self.live.source().backing.items;
        // SAFETY: this exclusive front loan keeps its known head linked until drop.
        &depot::raw::Arena::value(unsafe {
            depot::raw::Proof::<_, Initialized<Self>>::new((items, self.head))
        })
        .0
    }
}

impl<D, A: amount::Amount, E, K> Drop for Front<'_, '_, '_, D, A, E, K> {
    fn drop(&mut self) {
        let backing = &self.live.source().backing;
        // SAFETY: this exclusive front is still the live owner's charged head.
        unsafe {
            let key = backing.resources.key(*self.live.key());
            let owner = &mut (*reply::raw::Arena::entry(self.live)).state.owner;
            backing.retire_head(owner, key, self.head);
        }
    }
}
