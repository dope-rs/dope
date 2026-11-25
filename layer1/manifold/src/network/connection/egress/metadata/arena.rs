use std::{array, cell, marker, num};

use dope_core::driver::{self, route::Identity};
use o3::{alloc, base::cell::region};

use crate::network::connection::pool;
use dope_net::link::egress::create;
use crate::network::connection::egress::{credit, metadata};
use dope_net::link::egress::data::position;
use crate::network::connection::egress::metadata::{arena, lane};
use crate::network::connection::egress::metadata::pool::Pool;
use crate::network::connection::egress::reserve::demand;

pub struct Arena<'d, T, K: Copy = (), S = (), M = metadata::Local,
    O = (), D: demand::Mode = demand::Fallible, P: position::State = ()>
{
    pub(in crate) pool: Pool<'d, T, K, M, D, P>,
    pub(in crate) slots: Box<[S]>,
    owner: marker::PhantomData<O>,
}

pub struct Slot<'a, 'd, T, K: Copy, S,
    M = metadata::Local, D: demand::Mode = demand::Fallible, P: position::State = ()>
{
    pool: &'a Pool<'d, T, K, M, D, P>,
    state: &'a S,
    lane: dope_net::link::egress::lane::Lane,
}

#[derive(Debug)]
pub enum CreateError {
    Lanes(dope_net::link::egress::lane::Count),
    Allocation(alloc::Error),
}

impl<'d, T, K: Copy, S> Arena<'d, T, K, S> {
    pub fn try_new(
        token: &region::Token<region::Identity<'d>>,
        credits: Store<'d>,
    ) -> Result<Self, alloc::Error>
    where S: Default,
    {
        let slots = alloc::BoxSliceExt::try_default(credits.count.count().get())?;
        let pool = Pool::try_new(token, credits)?;
        Ok(Self { pool, slots, owner: marker::PhantomData })
    }
}

impl<'d, T, K: Copy, S, O, D: demand::Mode, P: position::State>
    Arena<'d, T, K, S, credit::Ready<'d>, O, D, P>
{
    pub(in crate) fn try_driver(
        token: &region::Token<region::Identity<'d>>,
        mode: D,
        credits: Store<'d>,
        owner: driver::Reference<'d>,
    ) -> Result<Self, create::Error>
    where S: Default,
    {
        let slots = alloc::BoxSliceExt::try_default(credits.count.count().get())
            .map_err(create::Error::Allocation)?;
        let pool = Pool::try_driver(token, mode, credits, owner)?;
        Ok(Self { pool, slots, owner: marker::PhantomData })
    }
}

impl<'d, T, K: Copy, S, M, O, D: demand::Mode, P: position::State>
    Arena<'d, T, K, S, M, O, D, P>
{
    pub fn len(&self) -> dope_net::link::egress::lane::LaneCount {
        self.pool.credit.store.count
    }

    pub fn config(&self) -> dope_net::link::egress::Config {
        self.pool.credit.store.config
    }

    pub fn get(&self, lane: dope_net::link::egress::lane::Lane) -> Option<Slot<'_, 'd, T, K, S, M, D, P>> {
        let state = self.slots.get(lane.index().into_usize())?;
        Some(Slot { pool: &self.pool, state, lane })
    }
}

impl<'d, T, K: Copy, S, M, D: demand::Mode,
    ID: Identity, P: position::State> Arena<'d, T, K, S, M, ID, D, P>
{
    pub(in crate) fn bind_mut(
        &mut self,
        key: pool::Key<'d, ID>,
    ) -> (&mut S, metadata::Queue<'_, 'd, T, K, M, D, P>) {
        let lane = dope_net::link::egress::lane::Lane::from_slot(key.lane());
        let state = unsafe { self.slots.get_unchecked_mut(key.index().into_usize()) };
        (state, metadata::Queue { pool: &self.pool, lane })
    }
}

impl<'d, T, K: Copy, S, M, D: demand::Mode, P: position::State>
    Copy for Slot<'_, 'd, T, K, S, M, D, P> {}

impl<'d, T, K: Copy, S, M, D: demand::Mode, P: position::State>
    Clone for Slot<'_, 'd, T, K, S, M, D, P>
{
    fn clone(&self) -> Self { *self }
}

impl<'a, 'd, T, K: Copy, S, M, D: demand::Mode, P: position::State>
    Slot<'a, 'd, T, K, S, M, D, P>
{
    pub fn state(self) -> &'a S { self.state }

    pub fn queue(self) -> metadata::Queue<'a, 'd, T, K, M, D, P> {
        metadata::Queue { pool: self.pool, lane: self.lane }
    }
}

pub struct Store<'d> {
    pub(in crate) shared: cell::Cell<[u32; 2]>,
    pub(in crate) config: dope_net::link::egress::Config,
    pub(in crate) count: dope_net::link::egress::lane::LaneCount,
    pub(in crate) lanes: Box<[lane::Lane<'d>]>,
}

impl<'d> Store<'d> {
    pub fn try_new(
        config: dope_net::link::egress::Config,
        lanes: num::NonZero<usize>,
    ) -> Result<Self, arena::CreateError> {
        use arena::CreateError;
        let lanes = dope_net::link::egress::lane::LaneCount::try_new(lanes).map_err(CreateError::Lanes)?;
        Self::try_lanes(config, lanes).map_err(CreateError::Allocation)
    }

    /// Distributes the fixed protected capacity exactly; each lane's reserve
    /// fits beside the shared portion and the remainder goes to the first lanes.
    pub fn try_lanes(
        config: dope_net::link::egress::Config,
        lanes: dope_net::link::egress::lane::LaneCount,
    ) -> Result<Self, alloc::Error> {
        let reserved = config.reserved();
        let reserved = [reserved.entries().raw(), reserved.resident().raw()];
        let count = lanes.position().get();
        let reserve = reserved.map(|amount| amount / count);
        let extra = reserved.map(|amount| amount % count);
        let states = alloc::BoxSliceExt::try_from_fn(count as usize, |index| {
            let reserve =
                array::from_fn(|axis| reserve[axis] + u32::from((index as u32) < extra[axis]));
            lane::Lane::new(reserve)
        })?;
        Ok(Self {
            shared: cell::Cell::new(config.shared_limit()),
            config,
            count: lanes,
            lanes: states,
        })
    }
}
