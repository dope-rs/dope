use dope_core::io::transfer;
use dope_net::link::egress::{
    Config,
    lane::{Capacity, Count, Lane},
};
use o3::{
    alloc,
    base::cell::region,
    depot::{
        arena::{
            linked::row,
            slab::sibling::{States, Table},
        },
        queue::pool::fair::credit::Accounts,
    },
};
use std::{iter, marker::PhantomData, num};

use crate::network::conn::egress::{
    metadata::{Local, Queue},
    reserve::demand,
};

type Slab<'d, T, K> = row::Slab<'d, T, K, transfer::NonZero, Accounts<row::Ends>, demand::Fallible>;

pub struct Arena<'d, T, K: Copy = (), S = ()> {
    table: Table<Slab<'d, T, K>, Box<[S]>>,
    config: Config,
    count: Capacity,
}

impl<'d, T, K: Copy, S> Arena<'d, T, K, S> {
    pub fn try_new(
        token: &region::Token<region::Identity<'d>>,
        credits: Store<'d>,
    ) -> Result<Self, alloc::Error>
    where
        S: Default,
    {
        let table = States::try_states(credits.accounts, iter::empty())?.try_slab(
            token,
            credits.config.entries().raw(),
            demand::Fallible,
        )?;
        Ok(Self {
            table,
            config: credits.config,
            count: credits.count,
        })
    }

    pub fn len(&self) -> Capacity {
        self.count
    }

    pub fn config(&self) -> Config {
        self.config
    }

    pub fn get(&self, lane: Lane) -> Option<Slot<'_, 'd, T, K, S>> {
        let (state, row) = self.table.get(lane.index().into_usize())?;
        Some(Slot {
            state,
            queue: Queue { row },
        })
    }
}

pub struct Slot<'a, 'd, T, K: Copy, S> {
    state: &'a S,
    queue: Queue<'a, 'd, T, K, Local>,
}

#[derive(Debug)]
pub enum CreateError {
    Lanes(Count),
    Allocation(alloc::Error),
}

impl<T, K: Copy, S> Copy for Slot<'_, '_, T, K, S> {}

impl<T, K: Copy, S> Clone for Slot<'_, '_, T, K, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, 'd, T, K: Copy, S> Slot<'a, 'd, T, K, S> {
    pub fn state(self) -> &'a S {
        self.state
    }

    pub fn queue(self) -> Queue<'a, 'd, T, K, Local> {
        self.queue
    }
}

pub struct Store<'d> {
    pub(crate) accounts: Accounts<row::Ends>,
    config: Config,
    count: Capacity,
    brand: PhantomData<region::Identity<'d>>,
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
        let accounts = Accounts::try_new(
            lanes.position(),
            config.shared_limit(),
            [reserved.entries().raw(), reserved.resident().raw()],
        )?;
        Ok(Self {
            accounts,
            config,
            count: lanes,
            brand: PhantomData,
        })
    }
}
