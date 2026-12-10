//! Fiber-native bounded reply storage, ordering, and backpressure.

use std::mem::size_of;

use crate::reply::retain::grant::amounts;
use crate::reply::usage::amount;
use o3::depot::{self, arena::linked, index::Initialized};
use std::mem;
type Registered<'s, A, P> = depot::raw::Proof<(&'s A, raw::Index), Initialized<P>>;
type Item<C, A> = (C, amounts::Value<A>);

pub mod input;
pub mod layout;
pub mod order;
pub mod raw;
pub mod recv;
pub mod retain;
pub mod usage;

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
pub struct BatchIter<'batch, C, A: amount::Amount> {
    inner: Option<linked::Iter<'batch, Item<C, A>>>,
}

impl<'batch, C, A: amount::Amount> Iterator for BatchIter<'batch, C, A> {
    type Item = &'batch C;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.as_mut()?.next()?;
        Some(&item.0)
    }
}

pub struct Batch<'s, 'd, D, A: amount::Amount, E = D, K = ()> {
    contents: Option<raw::Terminal<'s, 'd, D, A, E, K>>,
}

impl<D, A: amount::Amount, E, K> Batch<'_, '_, D, A, E, K> {
    pub fn front(&mut self) -> Option<impl AsRef<D>> {
        self.contents.as_mut()?.front()
    }

    pub fn len(&self) -> Length {
        self.contents
            .as_ref()
            .map_or(Length::ZERO, |slot| slot.owner().sum.len())
    }

    pub fn usage(&self) -> usage::Usage {
        self.contents
            .as_ref()
            .map_or(usage::Usage::ZERO, |slot| slot.owner().sum.usage())
    }

    pub fn iter(&self) -> BatchIter<'_, D, A> {
        BatchIter {
            inner: self.contents.as_ref().map(|slot| slot.view::<false>().1),
        }
    }

    pub fn view(&self) -> (usage::Usage, BatchIter<'_, D, A>) {
        match &self.contents {
            Some(slot) => {
                let (usage, iter) = slot.view::<true>();
                (usage, BatchIter { inner: Some(iter) })
            }
            None => (usage::Usage::ZERO, BatchIter { inner: None }),
        }
    }
}

const _: [(); mem::size_of::<Length>()] = [(); mem::size_of::<usize>()];
const _: [(); mem::size_of::<Batch<'_, '_, (), usage::Usage>>()] =
    [(); 2 * mem::size_of::<usize>()];

#[must_use = "arena work state must drive scheduling"]
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum Work {
    Idle,
    Pending,
}

const _: () = assert!(size_of::<Work>() == size_of::<u8>());

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Progress {
    Complete(order::Depth),
    Pending(order::Depth),
}

const _: () = assert!(size_of::<Progress>() == 2 * size_of::<order::Depth>());
