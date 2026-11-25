use std::{mem::MaybeUninit, task};

use dope_core::{driver::schedule::ready, io::transfer};
use o3::{
    base::cell::region,
    depot::{self, arena::linked::fifo::ends},
    mem::{Rejected, slot},
};

use crate::network::connection::egress;
use crate::network::connection::egress::{credit, reserve};
use dope_net::link::egress::data;
use dope_net::link::egress::data::position;
use crate::network::connection::egress::reserve::{demand, error};

pub mod arena;
pub mod batch;
pub mod front;
pub(in crate) mod lane;
pub(in crate) mod pool;

use pool::store::index::Index;

use dope_net::link::egress::lane::Lane;

pub struct Local;

pub struct Queue<'a, 'd, T, K: Copy, M = Local, D: demand::Mode = demand::Fallible, P: position::State = ()>
{
    pub(in crate) pool: &'a pool::Pool<'d, T, K, M, D, P>,
    pub(in crate) lane: Lane,
}

impl<'d, T, K: Copy, M,
    D: demand::Mode, P: position::State>
    Copy for Queue<'_, 'd, T, K, M, D, P> {}
impl<'d, T, K: Copy, M,
    D: demand::Mode, P: position::State>
    Clone for Queue<'_, 'd, T, K, M, D, P>
{
    fn clone(&self) -> Self { *self }
}

impl<'queue, 'd, T, K: Copy, M,
    D: demand::Mode, P: position::State>
    Queue<'queue, 'd, T, K, M, D, P>
{
    pub fn is_empty(&self) -> bool { self.state().is_empty() }

    pub fn pending(&self) -> egress::Pending {
        if self.is_empty() { egress::Pending::Absent } else { egress::Pending::Present }
    }

    pub fn can_acquire(&self, plan: batch::Plan) -> bool {
        credit::Lane::new(*self).account().can_charge(plan.amount())
    }

    pub(in crate) fn fits(&self, amount: credit::Amount) -> bool {
        credit::Lane::new(*self).account().fits(amount)
    }

    pub(in crate) fn state(&self) -> &'queue lane::Lane<'d> {
        credit::Lane::new(*self).account().state()
    }

    pub(in crate) fn append_reserved(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
    ) {
        let links = &self.state().links;
        let previous = links.back();
        token.borrow_mut(&self.pool.store.node(index).cell).occupied = true;
        if let Some(previous) = previous {
            self.pool.store.set_next(token, previous, Some(index));
        }
        unsafe { ends::Cell::push_back(depot::raw::Proof::new((links, index, previous))) };
    }
}

impl<'queue, 'd, T, K: Copy, M: credit::Access<'d>,
    D: demand::Mode, P: position::State>
    Queue<'queue, 'd, T, K, M, D, P>
{
    pub(in crate) fn try_one(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        geometry: dope_net::link::egress::Geometry,
    ) -> Result<Index<'d>, dope_net::link::egress::Admission> {
        let amount = credit::Amount::new(dope_net::link::egress::Entries::new(1), geometry.resident());
        let Some(front) = self.pool.store.free.front() else {
            return Err(dope_net::link::egress::Admission::Storage {
                lane: self.lane,
                requested: dope_net::link::egress::Credit::new(amount.entries(), amount.resident()),
                available: dope_net::link::egress::Entries::new(0),
            });
        };
        self.pool.credit.mode.try_acquire(token, self, amount)?;
        Ok(unsafe { depot::raw::HeadPop::apply(&self.pool.store, front, token) })
    }

    pub(in crate) unsafe fn publish_initialized(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
        geometry: dope_net::link::egress::Geometry,
        rest: dope_net::link::egress::Resident,
    ) {
        let cell = token.borrow_mut(&self.pool.store.node(index).cell);
        unsafe { cell.initialize(geometry, self.lane) };
        self.append_reserved(token, index);
        if rest != dope_net::link::egress::Resident::ZERO {
            let lane = credit::Lane::new(self);
            unsafe {
                lane.account().release(credit::Amount::new(dope_net::link::egress::Entries::new(0), rest));
            }
            lane.released(token);
        }
    }
}

impl<'queue, 'd, T, M: credit::Access<'d>,
    D: demand::Mode, P: position::State>
    Queue<'queue, 'd, T, (), M, D, P>
{
    pub(in crate) fn commit(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
        body: T,
        geometry: dope_net::link::egress::Geometry,
        rest: dope_net::link::egress::Resident,
    ) {
        let cell = token.borrow_mut(&self.pool.store.node(index).cell);
        cell.value.write((body, MaybeUninit::new(())));
        unsafe { self.publish_initialized(token, index, geometry, rest) };
    }

    pub fn try_enqueue(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        body: T,
    ) -> Result<(), Rejected<T, dope_net::link::egress::Rejection>>
    where T: data::raw::Payload<'d>,
    {
        let charge = dope_net::link::egress::Charge::of(&body);
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(cause) => return Err(Rejected::new(body, cause.into())),
        };
        let amount = credit::Amount::new(dope_net::link::egress::Entries::new(1), geometry.resident());
        if !self.fits(amount) {
            return Err(Rejected::new(body, dope_net::link::egress::Rejection::LaneCapacity { charge }));
        }
        let index = match self.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => return Err(Rejected::new(
                body, dope_net::link::egress::Rejection::Capacity { charge, cause },
            )),
        };
        self.commit(token, index, body, geometry, dope_net::link::egress::Resident::ZERO);
        Ok(())
    }

    pub fn try_insert(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        load: egress::NonEmpty<T>,
    ) -> Result<(), error::Capacity<T>> {
        let geometry = load.geometry();
        let index = match self.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => return Err(error::Capacity { load, cause }),
        };
        self.commit(token, index, load.into_inner(), geometry, dope_net::link::egress::Resident::ZERO);
        Ok(())
    }
}

impl<'queue, 'd, T, M: credit::Access<'d>, P: position::State>
    Queue<'queue, 'd, T, (), M, demand::Fallible, P>
{
    pub fn try_batch<'token>(
        self,
        token: &'token mut region::Token<region::Identity<'d>>,
        plan: batch::Plan,
    ) -> Result<batch::Draft<'queue, 'token, 'd, T, M, P>, dope_net::link::egress::Admission> {
        batch::Draft::try_new(self, token, plan)
    }
}

impl<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>
    Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>
{
    pub(in crate) fn poll_reserve<Q: reserve::Geometry>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        bounds: Q,
        target: ready::Target<'d>,
    ) -> task::Poll<Result<reserve::Slots<'d, Q>, dope_net::link::egress::Admission>> {
        use reserve::{Slots, bounds::Shape};
    
        let shape = match bounds.shape() {
            Err(empty) => return task::Poll::Ready(Ok(Slots::Empty(empty))),
            Ok(shape) => shape,
        };
        let queued = reserve::geometry::queued(bounds, Ok(shape));
        match self.pool.credit.mode.poll(token, self, queued, target) {
            task::Poll::Pending => return task::Poll::Pending,
            task::Poll::Ready(Err(cause)) => {
                return task::Poll::Ready(Err(dope_net::link::egress::Admission::Tickets {
                    lane: self.lane,
                    cause,
                }));
            }
            task::Poll::Ready(Ok(())) => {}
        }
        let reserved = match shape {
            Shape::First(proof) => self.pool.store.take_one(token)
                .map(|index| Slots::First(index, proof))
                .ok_or(dope_net::link::egress::Entries::new(0)),
            Shape::Second(proof) => self.pool.store.take_one(token)
                .map(|index| Slots::Second(index, proof))
                .ok_or(dope_net::link::egress::Entries::new(0)),
            Shape::Pair(proof) => self.pool.store.take_pair(token)
                .map(|(first, second)| Slots::Pair(first, second, proof)),
        };
        task::Poll::Ready(match reserved {
            Ok(slots) => Ok(slots),
            Err(available) => {
                self.refund(token, queued.amount());
                Err(dope_net::link::egress::Admission::Storage {
                    lane: self.lane,
                    requested: dope_net::link::egress::Credit::new(
                        queued.amount().entries(), queued.amount().resident(),
                    ),
                    available,
                })
            }
        })
    }
    
    pub(in crate) fn refund(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        amount: credit::Amount,
    ) {
        let lane = credit::Lane::new(self);
        unsafe { lane.account().release(amount) };
        lane.released(token);
    }
    
    pub(in crate) fn rollback<Q: reserve::Geometry>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        slots: reserve::Slots<'d, Q>,
        bounds: Q,
    ) {
        use reserve::Slots;
    
        let entries = match slots {
            Slots::Empty(_) => return,
            Slots::First(index, _) | Slots::Second(index, _) => {
                self.pool.store.recycle(token, index);
                dope_net::link::egress::Entries::new(1)
            }
            Slots::Pair(first, second, _) => {
                self.pool.store.recycle(token, second);
                self.pool.store.recycle(token, first);
                dope_net::link::egress::Entries::new(2)
            }
        };
        self.refund(token, credit::Amount::new(entries, bounds.resident()));
    }
    
    pub(in crate) fn rollback_one(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
        resident: dope_net::link::egress::Resident,
    ) {
        self.pool.store.recycle(token, index);
        self.refund(token, credit::Amount::new(dope_net::link::egress::Entries::new(1), resident));
    }

    pub fn cancel_wait(self, token: &mut region::Token<region::Identity<'d>>) {
        credit::Lane::new(self).cancel(token);
    }

    pub(in crate) fn take_front<'body>(
        self,
        token: &'body mut region::Token<region::Identity<'d>>,
    ) -> Option<slot::Occupied<'body, (T, MaybeUninit<K>)>>
    where 'queue: 'body,
    {
        let index = self.state().links.head()?;
        let node = self.pool.store.node(index);
        let (_, body) = unsafe {
            node.retire(self, credit::Lane::new(self).account(), index, token)
        };
        Some(body)
    }

    pub(in crate) fn acknowledged_front<'body>(
        self,
        account: credit::Account<'_, 'd>,
        cursor: &mut Option<Index<'d>>,
        bytes: &mut transfer::Len,
        token: &'body mut region::Token<region::Identity<'d>>,
    ) -> Option<slot::Occupied<'body, (T, MaybeUninit<K>)>>
    where 'queue: 'body,
    {
        let amount = bytes.nonzero()?;
        let index = (*cursor)?;
        let node = self.pool.store.node(index);
        let remaining = {
            let cell = token.borrow_mut(&node.cell);
            let stored = unsafe { cell.entry.assume_init_mut() };
            match stored.consume(transfer::Len::from_nonzero(amount)) {
                credit::Prefix::Partial => return None,
                credit::Prefix::Whole { remaining } => remaining,
            }
        };
        let (next, body) = unsafe { node.retire(self, account, index, token) };
        *cursor = next;
        *bytes = remaining;
        Some(body)
    }
}

const _: () = {
    assert!(std::mem::size_of::<Queue<
        'static, 'static, (), ()
    >>() == 2 * std::mem::size_of::<usize>());
};
