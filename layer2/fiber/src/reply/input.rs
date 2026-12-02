use o3::depot;

use crate::reply::{
    Item,
    arena::state::Signal,
    order,
    raw::Push,
    recv,
    retain::pool::{Acquire, Key, Owner},
    usage,
};

pub enum Target<'a, 's, 'd, D, A: usage::amount::Amount> {
    Single(Single<'a, 's, 'd, D, A>),
    Collected(Collected<'a, 's, 'd, D, A>),
    Discard,
}

pub struct Collected<'a, 's, 'd, D, A: usage::amount::Amount, const KINDS: usize = 1> {
    owner: &'a mut Owner<KINDS>,
    items: &'s depot::raw::Arena<Item<D, A>, (), false>,
    key: Key<'s, 'd>,
}

pub struct Single<'a, 's, 'd, D, A: usage::amount::Amount, const KINDS: usize = 1> {
    destination: Collected<'a, 's, 'd, D, A, KINDS>,
    signal: &'a mut Signal<'d>,
    accepted: [Option<recv::Accepted>; KINDS],
}

impl<'a, 's, 'd, D, A: usage::amount::Amount> Target<'a, 's, 'd, D, A> {
    pub(in crate::reply) fn new(
        owner: &'a mut Owner,
        items: &'s depot::raw::Arena<Item<D, A>, (), false>,
        key: Key<'s, 'd>,
        signal: &'a mut Signal<'d>,
    ) -> Result<Self, order::Front> {
        let accepted = owner.acceptance;
        let [Some(kind)] = accepted else {
            return Ok(Self::Discard);
        };
        let destination = Collected { owner, items, key };
        Ok(match kind {
            recv::Accepted::Unit => return Err(order::Front::Denied),
            recv::Accepted::Complete => Self::Collected(destination),
            _ => Self::Single(Single {
                destination,
                signal,
                accepted,
            }),
        })
    }
}

impl<'a, 's, 'd, D, A: usage::amount::Amount> Single<'a, 's, 'd, D, A, 0> {
    pub(in crate::reply) fn new(
        owner: &'a mut Owner<0>,
        items: &'s depot::raw::Arena<Item<D, A>, (), false>,
        key: Key<'s, 'd>,
        signal: &'a mut Signal<'d>,
    ) -> Self {
        Self {
            destination: Collected { owner, items, key },
            signal,
            accepted: [],
        }
    }
}

impl<'a, 's, 'd, D, A: usage::amount::Amount, const KINDS: usize> Single<'a, 's, 'd, D, A, KINDS> {
    pub fn reserve(
        self,
        amount: A,
    ) -> Result<Push<'a, 's, 'd, D, A, &'a mut Signal<'d>, KINDS>, Acquire> {
        self.destination
            .reserve_with(amount, self.accepted, self.signal)
    }
}

impl<'a, 's, 'd, D, A: usage::amount::Amount, const KINDS: usize>
    Collected<'a, 's, 'd, D, A, KINDS>
{
    fn reserve_with<S>(
        self,
        amount: A,
        accepted: [Option<recv::Accepted>; KINDS],
        signal: S,
    ) -> Result<Push<'a, 's, 'd, D, A, S, KINDS>, Acquire> {
        Push::reserve(self.items, self.owner, self.key, amount, accepted, signal)
    }
}

impl<'a, 's, 'd, D, A: usage::amount::Amount> Collected<'a, 's, 'd, D, A> {
    pub fn reserve(self, amount: A) -> Result<Push<'a, 's, 'd, D, A, ()>, Acquire> {
        self.reserve_with(amount, [Some(recv::Accepted::Complete)], ())
    }
}
