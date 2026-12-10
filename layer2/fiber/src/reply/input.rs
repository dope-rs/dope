use crate::reply;
use crate::reply::Item;
use crate::reply::order;
use crate::reply::recv;
use crate::reply::retain::pool::Key;
use crate::reply::retain::pool::owner::Owner;
use crate::reply::usage::Acquire;
use crate::reply::usage::amount;
use o3::depot;
pub enum Target<'a, 's, 'd, D, A: amount::Amount> {
    Single(Single<'a, 's, 'd, D, A>),
    Collected(Collected<'a, 's, 'd, D, A>),
    Discard,
}

pub struct Collected<'a, 's, 'd, D, A: amount::Amount, const KINDS: usize = 1> {
    pub(in crate::reply) owner: &'a mut Owner<KINDS>,
    pub(in crate::reply) items: &'s depot::raw::Arena<Item<D, A>, (), false>,
    pub(in crate::reply) key: Key<'s, 'd>,
}

pub struct Single<'a, 's, 'd, D, A: amount::Amount, const KINDS: usize = 1> {
    target: Collected<'a, 's, 'd, D, A, KINDS>,
    signal: &'a mut reply::raw::Signal<'d>,
    accepted: [Option<recv::Accepted>; KINDS],
}

impl<'a, 's, 'd, D, A: amount::Amount> Target<'a, 's, 'd, D, A> {
    pub(in crate::reply) fn new(
        target: Collected<'a, 's, 'd, D, A>,
        signal: &'a mut reply::raw::Signal<'d>,
    ) -> Result<Self, order::Front> {
        let accepted = target.owner.acceptance;
        let [Some(kind)] = accepted else {
            return Ok(Self::Discard);
        };
        Ok(match kind {
            recv::Accepted::Unit => return Err(order::Front::Denied),
            recv::Accepted::Complete => Self::Collected(target),
            _ => Self::Single(Single::new(target, signal, accepted)),
        })
    }
}

impl<'a, 's, 'd, D, A: amount::Amount, const KINDS: usize> Single<'a, 's, 'd, D, A, KINDS> {
    pub(in crate::reply) fn new(
        target: Collected<'a, 's, 'd, D, A, KINDS>,
        signal: &'a mut reply::raw::Signal<'d>,
        accepted: [Option<recv::Accepted>; KINDS],
    ) -> Self {
        Self {
            target,
            signal,
            accepted,
        }
    }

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

impl<'a, 's, 'd, D, A: amount::Amount, const KINDS: usize> Collected<'a, 's, 'd, D, A, KINDS> {
    pub fn reserve(
        self,
        amount: A,
    ) -> Result<reply::raw::Vacant<'a, 's, 'd, D, A, (), KINDS>, Acquire> {
        reply::raw::Vacant::reserve(
            self.items,
            self.owner,
            self.key,
            amount,
            [Some(recv::Accepted::Complete); KINDS],
            (),
        )
    }
}
