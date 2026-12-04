use std::ptr;
use crate::reply;
use crate::reply::Item;
use crate::reply::order;
use crate::reply::recv;
use crate::reply::retain::pool::Key;
use crate::reply::retain::pool::Owner;
use crate::reply::usage::Acquire;
use crate::reply::usage::InsertError;
use crate::reply::usage::amount;
use o3::depot;
use o3::mem::slot;
use std::mem::MaybeUninit;
pub enum Target<'a, 's, 'd, D, A: amount::Amount> {
    Single(Single<'a, 's, 'd, D, A>),
    Collected(Collected<'a, 's, 'd, D, A>),
    Discard,
}

pub struct Collected<'a, 's, 'd, D, A: amount::Amount, const KINDS: usize = 1> {
    owner: &'a mut Owner<KINDS>,
    items: &'s depot::raw::Arena<Item<D, A>, (), false>,
    key: Key<'s, 'd>,
}

pub struct Single<'a, 's, 'd, D, A: amount::Amount, const KINDS: usize = 1> {
    target: Collected<'a, 's, 'd, D, A, KINDS>,
    signal: &'a mut reply::raw::Signal<'d>,
    accepted: [Option<recv::Accepted>; KINDS],
}

impl<'a, 's, 'd, D, A: amount::Amount> Target<'a, 's, 'd, D, A> {
    pub(in crate::reply) fn new(
        owner: &'a mut Owner,
        items: &'s depot::raw::Arena<Item<D, A>, (), false>,
        key: Key<'s, 'd>,
        signal: &'a mut reply::raw::Signal<'d>,
    ) -> Result<Self, order::Front> {
        let accepted = owner.acceptance;
        let [Some(kind)] = accepted else {
            return Ok(Self::Discard);
        };
        let target = Collected { owner, items, key };
        Ok(match kind {
            recv::Accepted::Unit => return Err(order::Front::Denied),
            recv::Accepted::Complete => Self::Collected(target),
            _ => Self::Single(Single {
                target,
                signal,
                accepted,
            }),
        })
    }
}

impl<'a, 's, 'd, D, A: amount::Amount> Single<'a, 's, 'd, D, A, 0> {
    pub(in crate::reply) fn new(
        owner: &'a mut Owner<0>,
        items: &'s depot::raw::Arena<Item<D, A>, (), false>,
        key: Key<'s, 'd>,
        signal: &'a mut reply::raw::Signal<'d>,
    ) -> Self {
        Self {
            target: Collected { owner, items, key },
            signal,
            accepted: [],
        }
    }
}

impl<'a, 's, 'd, D, A: amount::Amount, const KINDS: usize> Single<'a, 's, 'd, D, A, KINDS> {
    pub fn reserve(
        self,
        amount: A,
    ) -> Result<reply::raw::Vacant<'a, 's, 'd, D, A, &'a mut reply::raw::Signal<'d>, KINDS>, Acquire>
    {
        reply::raw::Vacant::reserve(
            self.target.items,
            self.target.owner,
            self.target.key,
            amount,
            self.accepted,
            self.signal,
        )
    }
}

impl<'a, 's, 'd, D, A: amount::Amount> Collected<'a, 's, 'd, D, A> {
    pub fn reserve(self, amount: A) -> Result<reply::raw::Vacant<'a, 's, 'd, D, A, ()>, Acquire> {
        reply::raw::Vacant::reserve(
            self.items,
            self.owner,
            self.key,
            amount,
            [Some(recv::Accepted::Complete)],
            (),
        )
    }
}

pub(in crate::reply) trait Source<D> {
    fn write(self, place: &mut MaybeUninit<D>);
}

impl<D> Source<D> for D {
    fn write(self, place: &mut MaybeUninit<D>) {
        place.write(self);
    }
}

impl<D> Source<D> for slot::Occupied<'_, D> {
    fn write(self, place: &mut MaybeUninit<D>) {
        let mut source = self.into_uninit();
        // SAFETY: source and destination are disjoint exclusive loans. The consumed owner
        // leaves destruction of the moved value to the destination.
        unsafe { ptr::copy_nonoverlapping(source.get_mut().as_ptr(), place.as_mut_ptr(), 1) };

    }
}

impl<'a, 's, 'd, D, A: amount::Amount> Target<'a, 's, 'd, D, A> {
    pub(in crate::reply) fn insert<V: Source<D>>(
        self,
        value: V,
        amount: A,
    ) -> Result<(), InsertError<V>> {
        match self {
            Self::Discard => {}
            Self::Single(single) => single
                .target
                .insert(value, amount, single.accepted, single.signal)?
                .notify(),
            Self::Collected(target) => {
                target.insert(value, amount, [Some(recv::Accepted::Complete)], ())?
            }
        }
        Ok(())
    }
}

impl<D, A: amount::Amount> Collected<'_, '_, '_, D, A> {
    fn insert<V: Source<D>, S>(
        self,
        value: V,
        amount: A,
        accepted: [Option<recv::Accepted>; 1],
        signal: S,
    ) -> Result<S, InsertError<V>> {
        let mut slot = match reply::raw::Vacant::reserve(
            self.items, self.owner, self.key, amount, accepted, signal,
        ) {
            Ok(slot) => slot,
            Err(cause) => return Err(cause.insert(value)),
        };
        value.write(slot.get_mut());
        // SAFETY: the admitted footprint came from this exact source before its consuming move.
        Ok(unsafe { slot.publish() })
    }
}
