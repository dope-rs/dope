//! Fiber-native bounded reply storage, ordering, and backpressure.

use std::mem;

use o3::{
    alloc,
    base::cell::region,
    depot::{
        self,
        arena::{linked, slab},
        index::Initialized,
    },
};

use crate::reply::{
    arena::{backing::Backing, state},
    retain::pool,
};

mod arena;
pub mod input;
pub mod layout;
pub mod order;
pub mod raw;
pub mod recv;
pub mod retain;
mod slot;
pub mod usage;

pub use arena::{
    Arena,
    lanes::{Error, Lane, LaneIndex, Released},
    progress::{Progress, Work},
    state::Push,
};
pub(crate) use slot::State;
pub(in crate::reply) use slot::{Failed, Item};
pub use slot::{Failure, Slot};

/// One original lane and its exclusive registration loan.
#[must_use = "registration must be consumed"]
pub struct Registration<L, T> {
    lane: L,
    token: T,
}

/// Number of entries currently held by a reply arena or completed batch.
#[derive(Clone, Copy, Default, Eq, Ord, PartialEq, PartialOrd, Debug)]
#[repr(transparent)]
pub struct Length(pub(in crate::reply) usize);

impl Length {
    pub const ZERO: Self = Self(0);

    pub(in crate::reply) const fn new(entries: usize) -> Self {
        Self(entries)
    }

    /// Returns the exact entry count for presentation or sizing.
    pub const fn get(self) -> usize {
        self.0
    }
}

/// Immutable traversal of one completed reply batch.
pub struct BatchIter<'batch, C, A: usage::amount::Amount> {
    inner: Option<linked::Iter<'batch, Item<C, A>>>,
}

impl<'batch, C, A: usage::amount::Amount> BatchIter<'batch, C, A> {
    pub(in crate::reply) const fn new(inner: Option<linked::Iter<'batch, Item<C, A>>>) -> Self {
        Self { inner }
    }
}

impl<'batch, C, A: usage::amount::Amount> Iterator for BatchIter<'batch, C, A> {
    type Item = &'batch C;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.as_mut()?.next()?;
        Some(&item.0)
    }
}

pub struct Batch<'s, 'd, D, A: usage::amount::Amount, E = D, K = ()> {
    contents: Option<Terminal<'s, 'd, D, A, E, K>>,
}

struct Terminal<'s, 'd, D, A: usage::amount::Amount, E, K> {
    arena: &'s Arena<'d, D, A, E, K>,
    index: state::Index,
}

impl<'s, 'd, D, A: usage::amount::Amount, E, K> Terminal<'s, 'd, D, A, E, K> {
    fn owner(&self) -> *mut pool::Owner {
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<Self>>::new((&self.arena.slots, self.index.into()))
        };
        let entry = slab::Store::value_ptr(live);
        unsafe { &raw mut (*entry).state.owner }
    }

    fn len(&self) -> Length {
        unsafe { &*self.owner() }.len()
    }

    fn usage(&self) -> usage::Usage {
        unsafe { &*self.owner() }.usage()
    }

    fn iter(&self) -> linked::Iter<'_, Item<D, A>> {
        unsafe { self.arena.backing.items.fifo_iter(&(*self.owner()).data) }
    }
}

impl<D, A: usage::amount::Amount, E, K> Drop for Terminal<'_, '_, D, A, E, K> {
    fn drop(&mut self) {
        unsafe { self.arena.backing.resources.key(self.index) }.defer_retire();
    }
}

impl<'s, 'd, D, A: usage::amount::Amount, E, K> Batch<'s, 'd, D, A, E, K> {
    pub fn front(&mut self) -> Option<impl AsRef<D> + '_> {
        let terminal = self.contents.as_mut()?;
        let index = unsafe { &*terminal.owner() }.data.head()?;
        Some(Front { terminal, index })
    }
}

struct Front<'a, 's, 'd, D, A: usage::amount::Amount, E, K> {
    terminal: &'a mut Terminal<'s, 'd, D, A, E, K>,
    index: linked::raw::Index,
}

impl<D, A: usage::amount::Amount, E, K> Front<'_, '_, '_, D, A, E, K> {
    fn item(&self) -> &Item<D, A> {
        depot::raw::Arena::value(unsafe {
            depot::raw::Proof::<_, Initialized<Self>>::new((
                &self.terminal.arena.backing.items,
                self.index,
            ))
        })
    }
}

impl<D, A: usage::amount::Amount, E, K> AsRef<D> for Front<'_, '_, '_, D, A, E, K> {
    fn as_ref(&self) -> &D {
        &self.item().0
    }
}

impl<D, A: usage::amount::Amount, E, K> Drop for Front<'_, '_, '_, D, A, E, K> {
    fn drop(&mut self) {
        let amount = self.item().1;
        let owner = unsafe { &mut *self.terminal.owner() };
        let backing = &self.terminal.arena.backing;
        let node = depot::raw::Arena::fifo_detach(unsafe {
            depot::raw::Proof::new(((&backing.items, &mut owner.data), self.index))
        });
        drop(node);
        let key = unsafe { backing.resources.key(self.terminal.index) };
        unsafe { pool::Payload::new(&mut owner.sum, key).remove(amount) }.retire();
    }
}

impl<'s, 'd, C, A: usage::amount::Amount, E, K> Batch<'s, 'd, C, A, E, K> {
    pub fn len(&self) -> Length {
        self.contents.as_ref().map_or(Length::ZERO, Terminal::len)
    }

    pub fn usage(&self) -> usage::Usage {
        self.contents
            .as_ref()
            .map_or(usage::Usage::ZERO, Terminal::usage)
    }

    pub fn iter(&self) -> BatchIter<'_, C, A> {
        BatchIter::new(self.contents.as_ref().map(Terminal::iter))
    }
}

const _: [(); mem::size_of::<Length>()] = [(); mem::size_of::<usize>()];
const _: [(); mem::size_of::<Batch<'static, 'static, (), usage::Usage>>()] =
    [(); 2 * mem::size_of::<usize>()];

pub struct Storage<
    'region,
    D,
    A: usage::amount::Amount,
    const ONE: bool = false,
    const KINDS: usize = 1,
> {
    backing: Backing<'region, D, A>,
    layout: layout::Layout<ONE>,
    proof: region::Identity<'region>,
}

impl<'region, D, A: usage::amount::Amount, const ONE: bool, const KINDS: usize>
    Storage<'region, D, A, ONE, KINDS>
{
    pub fn try_new(
        layout: layout::Layout<ONE>,
        proof: region::Identity<'region>,
    ) -> Result<Self, alloc::Error> {
        const { assert!(KINDS <= 1) };
        Ok(Self {
            backing: Backing::try_new(layout)?,
            layout,
            proof,
        })
    }
}
