//! Fiber-native bounded reply storage, ordering, and backpressure.

use crate::reply::usage::amount;
use o3::{
    depot::queue::pool::fair::credit,
    mem::{Lease, Return},
};
use std::mem::size_of;

type Record<'d, E, K, const KINDS: usize> =
    credit::Record<K, store::State<'d, E>, [Option<recv::Accepted>; KINDS]>;
type Items<D, A, const ONE: bool> = credit::Items<D, <A as amount::Amount>::Packed, ONE>;
type Installed<'d, D, A, E, K, const ONE: bool, const KINDS: usize, P> =
    credit::Installed<'d, P, Record<'d, E, K, KINDS>, retain::Wake<'d>, Items<D, A, ONE>>;
type Route<'s, 'd, D, A, E, K, const ONE: bool, const KINDS: usize, P> =
    credit::Route<'s, 'd, P, Record<'d, E, K, KINDS>, retain::Wake<'d>, Items<D, A, ONE>>;
type Receipt<'s, 'd, D, A, E, K, const ONE: bool, const KINDS: usize, P, const N: usize = 0> =
    credit::Receipt<'s, 'd, P, Record<'d, E, K, KINDS>, retain::Wake<'d>, N, Items<D, A, ONE>>;
type Response<'s, 'd, D, A, E, K, const ONE: bool, const KINDS: usize, P> =
    store::Receiver<&'s store::Arena<'d, D, A, E, K, ONE, KINDS, P>>;

pub mod input;
pub mod layout;
pub mod order;
pub mod recv;
pub mod retain;
pub mod store;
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

type Completed<'s, 'd, D, A, E, K, P> = credit::Finished<Receipt<'s, 'd, D, A, E, K, false, 1, P>>;

pub struct Batch<'s, 'd, D, A: amount::Amount, E = D, K = (), P = ((), ())> {
    contents: Option<Completed<'s, 'd, D, A, E, K, P>>,
}

struct BatchIter<I>(Option<I>);

impl<I: Iterator> Iterator for BatchIter<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        self.0.as_mut()?.next()
    }
}

impl<D, A: amount::Amount, E, K, P> Batch<'_, '_, D, A, E, K, P> {
    pub fn front(&mut self) -> Option<impl AsRef<D>> {
        let front = self.contents.as_mut()?.observe().2.front()?;
        Some(Head(Lease::new(front, ())))
    }

    pub fn len(&self) -> Length {
        self.contents
            .as_ref()
            .map_or(Length::ZERO, |slot| Length::new(slot.view().queued()[0]))
    }

    pub fn usage(&self) -> usage::Usage {
        self.contents
            .as_ref()
            .map_or(usage::Usage::ZERO, |slot| usage(slot.view().queued()))
    }

    pub fn iter(&self) -> impl Iterator<Item = &D> {
        BatchIter(self.contents.as_ref().map(|slot| slot.view().iter()))
    }

    pub fn view(&self) -> (usage::Usage, impl Iterator<Item = &D>) {
        let queue = self.contents.as_ref().map(credit::Finished::view);
        let used = queue
            .as_ref()
            .map_or(usage::Usage::ZERO, |queue| usage(queue.queued()));
        (used, BatchIter(queue.map(credit::ChainRef::iter)))
    }
}

fn usage([_, values, bytes]: [usize; 3]) -> usage::Usage {
    usage::Usage::new(usage::Bytes::new(bytes), values)
}

impl<D, A: amount::Amount, E, K, P> Drop for Batch<'_, '_, D, A, E, K, P> {
    fn drop(&mut self) {
        if let Some(finished) = self.contents.take() {
            store::Receiver::<&store::Arena<'_, D, A, E, K, false, 1, P>>(finished.into_inner())
                .retire();
        }
    }
}

struct Head<F: Return<Item = ()>>(Lease<F>);

impl<D, A: credit::Packed> AsRef<D>
    for Head<credit::Front<'_, '_, '_, D, A, retain::Wake<'_>, false, true>>
{
    fn as_ref(&self) -> &D {
        self.0.sink().get()
    }
}

const _: [(); size_of::<Length>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Batch<'_, '_, (), usage::Usage>>()] = [(); 2 * size_of::<usize>()];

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
