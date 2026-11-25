use o3::depot;
use crate::reply::{
    Item, arena::state::Signal, order, recv,
    retain::pool::{Acquire, Key, Owner},
    slot::Push,
    usage::{self, Build, Footprint, Grouped},
};

pub enum Target<'a, 's, 'd, D: Footprint> {
    Single(Single<'a, 's, 'd, D>),
    Collected(Collected<'a, 's, 'd, D>),
    Discard,
}

pub struct Collected<'a, 's, 'd, D: Footprint> {
    owner: &'a mut Owner,
    items: &'s depot::raw::Arena<Item<D>, (), false>,
    key: Key<'s, 'd>,
}

pub struct Single<'a, 's, 'd, D: Footprint> {
    destination: Collected<'a, 's, 'd, D>,
    signal: &'a mut Signal<'d>,
    accepted: recv::Accepted,
}

impl<'a, 's, 'd, D: Footprint> Target<'a, 's, 'd, D> {
    pub(in crate::reply) fn new(
        owner: &'a mut Owner,
        items: &'s depot::raw::Arena<Item<D>, (), false>,
        key: Key<'s, 'd>,
        signal: &'a mut Signal<'d>,
    ) -> Result<Self, order::Front> {
        let Some(accepted) = owner.acceptance else {
            return Ok(Self::Discard);
        };
        let destination = Collected { owner, items, key };
        Ok(match accepted {
            recv::Accepted::Unit => return Err(order::Front::Denied),
            recv::Accepted::Complete => Self::Collected(destination),
            _ => Self::Single(Single { destination, signal, accepted }),
        })
    }

    pub(in crate::reply) fn reserve(
        self,
        amount: D::Amount,
    ) -> Result<Option<Push<'a, 's, 'd, D>>, Acquire> {
        match self {
            Self::Discard => Ok(None),
            Self::Single(single) => single.reserve(amount).map(Some),
            Self::Collected(collected) => collected
                .reserve(amount, recv::Acceptance::Collected, None)
                .map(Some),
        }
    }
}

impl<'a, 's, 'd, D: Footprint> Single<'a, 's, 'd, D> {
    fn reserve(self, amount: D::Amount) -> Result<Push<'a, 's, 'd, D>, Acquire> {
        self.destination.reserve(
            amount,
            self.accepted.acceptance(),
            self.accepted.observes_data().then_some(self.signal),
        )
    }

    pub fn try_build<B: Build<D>>(
        self,
        builder: B,
    ) -> Result<(), usage::PushError<B, B::Error, D>> {
        let declared = builder.usage();
        let held = match self.reserve(declared) {
            Ok(held) => held,
            Err(cause) => return Err(Reject::Acquire(cause).build(builder)),
        };
        let value = usage::build(builder, declared)?;
        held.commit(value);
        Ok(())
    }
}

impl<'a, 's, 'd, D: Footprint> Collected<'a, 's, 'd, D> {
    fn reserve<S>(
        self,
        amount: D::Amount,
        policy: recv::Acceptance,
        signal: S,
    ) -> Result<Push<'a, 's, 'd, D, S>, Acquire> {
        Push::reserve(self.items, self.owner, self.key, amount, policy, signal)
    }

    pub fn try_build<B>(self, builder: B) -> Result<(), usage::PushError<B, B::Error, D::Group>>
    where
        D: Grouped,
        B: Build<D::Group>,
    {
        let declared = builder.usage();
        let held = match self.reserve(declared, recv::Acceptance::Collected, ()) {
            Ok(held) => held,
            Err(cause) => return Err(Reject::Acquire(cause).build(builder)),
        };
        let value = usage::build(builder, declared)?;
        held.insert(value.into());
        Ok(())
    }
}

pub(in crate::reply) enum Reject {
    Front(order::Front),
    Acquire(Acquire),
}

impl From<Acquire> for Reject {
    fn from(cause: Acquire) -> Self { Self::Acquire(cause) }
}

impl Reject {
    pub(in crate::reply) fn build<B, E, V>(self, builder: B) -> usage::PushError<B, E, V> {
        match self {
            Self::Acquire(Acquire::Backpressure(cause)) =>
                usage::PushError::Backpressure { builder, cause },
            Self::Acquire(Acquire::Capacity(cause)) =>
                usage::PushError::Capacity { builder, cause },
            Self::Front(front) => usage::PushError::Front { builder, front },
        }
    }

    pub(in crate::reply) fn insert<V>(self, value: V) -> usage::InsertError<V> {
        match self {
            Self::Acquire(Acquire::Backpressure(cause)) =>
                usage::InsertError::Backpressure { value, cause },
            Self::Acquire(Acquire::Capacity(cause)) =>
                usage::InsertError::Capacity { value, cause },
            Self::Front(front) => usage::InsertError::Front { value, front },
        }
    }
}
