use dope_core::driver::{self, route::Identity};
use dope_net::link::egress::{
    Config, create,
    data::position,
    lane::{Capacity, Count, Lane},
};
use o3::{
    alloc::{self, array},
    base::cell::region,
};
use std::{array::from_fn, cell, num, ops};

use crate::network::conn::{
    egress::{
        credit,
        metadata::{self, lane, pool::Pool, sealed::slots::Slots},
        reserve::demand,
    },
    pool,
};

pub struct Arena<
    'd,
    T,
    K: Copy = (),
    S = (),
    M = metadata::Local,
    O = (),
    D: demand::Mode = demand::Fallible,
    P: position::State = (),
> {
    pub(crate) pool: Pool<'d, T, K, M, D, P>,
    slots: Slots<'d, S, O>,
}

impl<'d, T, K: Copy, S> Arena<'d, T, K, S> {
    pub fn try_new(
        token: &region::Token<region::Identity<'d>>,
        credits: Store<'d>,
    ) -> Result<Self, alloc::Error>
    where
        S: Default,
    {
        let slots = Slots::try_new(credits.count)?;
        let pool = Pool::try_new(token, credits)?;
        Ok(Self { pool, slots })
    }
}

impl<'d, T, K: Copy, S, O, D: demand::Mode, P: position::State>
    Arena<'d, T, K, S, credit::Ready<'d>, O, D, P>
{
    pub(crate) fn try_driver(
        token: &region::Token<region::Identity<'d>>,
        mode: D,
        credits: Store<'d>,
        owner: driver::Reference<'d>,
    ) -> Result<Self, create::Error>
    where
        S: Default,
    {
        let slots = Slots::try_new(credits.count).map_err(create::Error::Allocation)?;
        let pool = Pool::try_driver(token, mode, credits, owner)?;
        Ok(Self { pool, slots })
    }
}

impl<'d, T, K: Copy, S, M, O, D: demand::Mode, P: position::State> Arena<'d, T, K, S, M, O, D, P> {
    pub fn len(&self) -> Capacity {
        self.pool.credit.store.count
    }

    pub fn config(&self) -> Config {
        self.pool.credit.store.config
    }

    pub fn get(&self, lane: Lane) -> Option<Slot<'_, 'd, T, K, S, M, D, P>> {
        let state = self.slots.get(lane)?;
        Some(Slot {
            pool: &self.pool,
            state,
            lane,
        })
    }
}

impl<'d, T, K: Copy, S, M, D: demand::Mode, ID: Identity, P: position::State>
    Arena<'d, T, K, S, M, ID, D, P>
{
    pub(crate) fn bind_mut(
        &mut self,
        key: pool::Key<'d, ID>,
    ) -> (&mut S, metadata::Queue<'_, 'd, T, K, M, D, P>) {
        let lane = Lane::from_slot(key.lane());
        let state = self.slots.bind(key);
        (
            state,
            metadata::Queue {
                pool: &self.pool,
                lane,
            },
        )
    }
}

pub struct Slot<
    'a,
    'd,
    T,
    K: Copy,
    S,
    M = metadata::Local,
    D: demand::Mode = demand::Fallible,
    P: position::State = (),
> {
    pool: &'a Pool<'d, T, K, M, D, P>,
    state: &'a S,
    lane: Lane,
}

#[derive(Debug)]
pub enum CreateError {
    Lanes(Count),
    Allocation(alloc::Error),
}

impl<T, K: Copy, S, M, D: demand::Mode, P: position::State> Copy
    for Slot<'_, '_, T, K, S, M, D, P>
{
}

impl<T, K: Copy, S, M, D: demand::Mode, P: position::State> Clone
    for Slot<'_, '_, T, K, S, M, D, P>
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, 'd, T, K: Copy, S, M, D: demand::Mode, P: position::State> Slot<'a, 'd, T, K, S, M, D, P> {
    pub fn state(self) -> &'a S {
        self.state
    }

    pub fn queue(self) -> metadata::Queue<'a, 'd, T, K, M, D, P> {
        metadata::Queue {
            pool: self.pool,
            lane: self.lane,
        }
    }
}

pub struct Store<'d> {
    pub(crate) shared: cell::Cell<[u32; 2]>,
    pub(crate) config: Config,
    pub(crate) count: Capacity,
    pub(crate) lanes: Box<[lane::Lane<'d>]>,
}

impl Store<'_> {
    pub fn try_new(config: Config, lanes: num::NonZero<usize>) -> Result<Self, CreateError> {
        let lanes = Capacity::try_new(lanes).map_err(CreateError::Lanes)?;
        Self::try_lanes(config, lanes).map_err(CreateError::Allocation)
    }

    /// Distributes the fixed protected capacity exactly; each lane's reserve
    /// fits beside the shared portion and the remainder goes to the first lanes.
    pub fn try_lanes(config: Config, lanes: Capacity) -> Result<Self, alloc::Error> {
        let reserved = config.reserved();
        let reserved = [reserved.entries().raw(), reserved.resident().raw()];
        let count = lanes.position().get();
        let reserve = reserved.map(|amount| amount / count);
        let extra = reserved.map(|amount| amount % count);
        let mut fill = array::raw::Fill::new(array::raw::Block::try_new(count as usize, ())?);
        let states = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let index = vacant.index();
                    let reserve =
                        from_fn(|axis| reserve[axis] + u32::from((index as u32) < extra[axis]));
                    vacant.insert(lane::Lane::new(reserve))
                }
                ops::ControlFlow::Break(block) => break block.into_boxed(),
            };
        };
        Ok(Self {
            shared: cell::Cell::new(config.shared_limit()),
            config,
            count: lanes,
            lanes: states,
        })
    }
}
