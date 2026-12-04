use std::{
    mem::{self, ManuallyDrop, MaybeUninit},
    task,
};

use dope_core::{driver::schedule::ready, io::transfer};
use o3::{
    base::cell::region,
    depot::{self, arena::linked::fifo::ends},
    mem::{Rejected, slot},
};

use crate::network::conn::egress::reserve::{demand, error};
use crate::network::conn::egress::{NonEmpty, Pending};
use crate::network::conn::egress::{credit, reserve};
use credit::Access as _;
use dope_net::link::egress::{self, data, data::position};

pub mod arena;
pub mod batch;
pub(crate) mod lane;
pub(crate) mod pool;

use pool::store::index::Index;

use dope_net::link::egress::lane::Lane;

pub struct Local;

pub struct Queue<
    'a,
    'd,
    T,
    K: Copy = (),
    M = credit::Ready<'d>,
    D: demand::Mode = demand::Fallible,
    P: position::State = <T as data::raw::Payload<'d>>::Position,
> {
    pub(crate) pool: &'a pool::Pool<'d, T, K, M, D, P>,
    pub(crate) lane: Lane,
}

impl<'d, T, K: Copy, M, D: demand::Mode, P: position::State> Copy for Queue<'_, 'd, T, K, M, D, P> {}
impl<'d, T, K: Copy, M, D: demand::Mode, P: position::State> Clone
    for Queue<'_, 'd, T, K, M, D, P>
{
    fn clone(&self) -> Self {
        *self
    }
}

impl<'queue, 'd, T, K: Copy, M, D: demand::Mode, P: position::State>
    Queue<'queue, 'd, T, K, M, D, P>
{
    pub fn is_empty(&self) -> bool {
        self.state().is_empty()
    }

    pub fn pending(&self) -> Pending {
        if self.is_empty() {
            Pending::Absent
        } else {
            Pending::Present
        }
    }

    pub fn can_acquire(&self, plan: batch::Plan) -> bool {
        credit::Lane::new(*self).account().can_charge(plan.amount())
    }

    pub(crate) fn state(&self) -> &'queue lane::Lane<'d> {
        credit::Lane::new(*self).account().state()
    }

    pub(crate) fn append(self, token: &mut region::Token<region::Identity<'d>>, index: Index<'d>) {
        let links = &self.state().links;
        let previous = links.back();
        token.borrow_mut(&self.pool.store.node(index).cell).occupied = true;
        if let Some(previous) = previous {
            self.pool.store.set_next(token, previous, Some(index));
        }
        unsafe { ends::Cell::push_back(depot::raw::Proof::new((links, index, previous))) };
    }
}

impl<'queue, 'd, T, K: Copy, M: credit::Access<'d>, D: demand::Mode, P: position::State>
    Queue<'queue, 'd, T, K, M, D, P>
{
    pub(crate) fn try_one(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        geometry: egress::Geometry,
    ) -> Result<Index<'d>, egress::Admission> {
        let amount = credit::Amount::new(egress::Entries::new(1), geometry.resident());
        let Some(front) = self.pool.store.free.front() else {
            return Err(egress::Admission::Storage {
                lane: self.lane,
                requested: egress::Credit::new(amount.entries(), amount.resident()),
                available: egress::Entries::new(0),
            });
        };
        self.pool.credit.mode.try_acquire(token, self, amount)?;
        Ok(unsafe { depot::raw::HeadPop::apply(&self.pool.store, front, token) })
    }

    pub(crate) unsafe fn publish(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
        geometry: egress::Geometry,
        rest: egress::Resident,
    ) {
        let cell = token.borrow_mut(&self.pool.store.node(index).cell);
        unsafe { cell.initialize(geometry, self.lane) };
        self.append(token, index);
        if rest != egress::Resident::ZERO {
            let lane = credit::Lane::new(self);
            M::refund(
                token,
                lane,
                lane.account(),
                credit::Amount::new(egress::Entries::new(0), rest),
            );
        }
    }
}

impl<'queue, 'd, T, M: credit::Access<'d>, D: demand::Mode, P: position::State>
    Queue<'queue, 'd, T, (), M, D, P>
{
    pub(crate) fn commit(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
        body: T,
        geometry: egress::Geometry,
        rest: egress::Resident,
    ) {
        let cell = token.borrow_mut(&self.pool.store.node(index).cell);
        cell.value.write((body, MaybeUninit::new(())));
        unsafe { self.publish(token, index, geometry, rest) };
    }

    pub fn try_enqueue(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        body: T,
    ) -> Result<(), Rejected<T, egress::Rejection>>
    where
        T: data::raw::Payload<'d>,
    {
        let charge = egress::Charge::of(&body);
        let geometry = match charge.try_geometry() {
            Ok(geometry) => geometry,
            Err(cause) => return Err(Rejected::new(body, cause.into())),
        };
        let amount = credit::Amount::new(egress::Entries::new(1), geometry.resident());
        if !credit::Lane::new(self).account().fits(amount) {
            return Err(Rejected::new(
                body,
                egress::Rejection::LaneCapacity { charge },
            ));
        }
        let index = match self.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => {
                return Err(Rejected::new(
                    body,
                    egress::Rejection::Capacity { charge, cause },
                ));
            }
        };
        self.commit(token, index, body, geometry, egress::Resident::ZERO);
        Ok(())
    }

    pub fn try_insert(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        load: NonEmpty<T>,
    ) -> Result<(), error::Capacity<T>> {
        let geometry = load.geometry();
        let index = match self.try_one(token, geometry) {
            Ok(index) => index,
            Err(cause) => return Err(error::Capacity { load, cause }),
        };
        self.commit(
            token,
            index,
            load.into_inner(),
            geometry,
            egress::Resident::ZERO,
        );
        Ok(())
    }
}

impl<'queue, 'd, T, K: Copy, D: demand::Mode, P: position::State>
    Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>
{
    pub(crate) fn poll_reserve<Q: reserve::Geometry>(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        bounds: Q,
        target: ready::Target<'d>,
    ) -> task::Poll<Result<Q::Slots<'d>, egress::Admission>> {
        let queued = credit::Queued::new(Q::ENTRIES, bounds.resident());
        match self.pool.credit.mode.poll(token, self, queued, target) {
            task::Poll::Pending => return task::Poll::Pending,
            task::Poll::Ready(Err(cause)) => {
                return task::Poll::Ready(Err(egress::Admission::Tickets {
                    lane: self.lane,
                    cause,
                }));
            }
            task::Poll::Ready(Ok(())) => {}
        }
        // SAFETY: the preceding poll charged this exact queue for these slots.
        task::Poll::Ready(match unsafe { bounds.take(self, token) } {
            Ok(slots) => Ok(slots),
            Err(free) => {
                let lane = credit::Lane::new(self);
                credit::Ready::refund(token, lane, lane.account(), queued.amount());
                Err(egress::Admission::Storage {
                    lane: self.lane,
                    requested: egress::Credit::new(
                        queued.amount().entries(),
                        queued.amount().resident(),
                    ),
                    available: free,
                })
            }
        })
    }

    pub(crate) fn rollback_one(
        self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
        resident: egress::Resident,
    ) {
        self.pool.store.recycle(token, index);
        let lane = credit::Lane::new(self);
        credit::Ready::refund(
            token,
            lane,
            lane.account(),
            credit::Amount::new(egress::Entries::new(1), resident),
        );
    }

    pub(crate) fn take_front<'body>(
        self,
        token: &'body mut region::Token<region::Identity<'d>>,
    ) -> Option<slot::Occupied<'body, (T, MaybeUninit<K>)>>
    where
        'queue: 'body,
    {
        let index = self.state().links.head()?;
        let node = self.pool.store.node(index);
        let (_, body) =
            unsafe { node.retire(self, credit::Lane::new(self).account(), index, token) };
        Some(body)
    }

    pub(crate) fn acknowledge<'body>(
        self,
        account: credit::Account<'_, 'd>,
        cursor: &mut Option<Index<'d>>,
        bytes: &mut transfer::Len,
        token: &'body mut region::Token<region::Identity<'d>>,
    ) -> Option<slot::Occupied<'body, (T, MaybeUninit<K>)>>
    where
        'queue: 'body,
    {
        let amount = bytes.nonzero()?;
        let index = (*cursor)?;
        let node = self.pool.store.node(index);
        let rest = {
            let cell = token.borrow_mut(&node.cell);
            let stored = unsafe { cell.entry.assume_init_mut() };
            match stored.consume(transfer::Len::from_nonzero(amount)) {
                credit::Prefix::Partial => return None,
                credit::Prefix::Whole { remaining: rest } => rest,
            }
        };
        let (next, body) = unsafe { node.retire(self, account, index, token) };
        *cursor = next;
        *bytes = rest;
        Some(body)
    }
}

const _: () = {
    assert!(
        mem::size_of::<Queue<'static, 'static, (), (), Local, demand::Fallible, ()>>()
            == 2 * mem::size_of::<usize>()
    );
};

pub struct Front<'queue, 'token, 'd, T> {
    queue: Queue<'queue, 'd, T, (), Local, demand::Fallible, ()>,
    index: Index<'d>,
    token: &'token mut region::Token<region::Identity<'d>>,
}

impl<'queue, 'token, 'd, T> Front<'queue, 'token, 'd, T> {
    pub fn get(&self) -> &T {
        let cell = self
            .token
            .borrow(&self.queue.pool.store.node(self.index).cell);
        unsafe { &cell.value.assume_init_ref().0 }
    }

    pub fn into_inner(self) -> T {
        let mut front = ManuallyDrop::new(self);
        let queue = front.queue;
        let index = front.index;
        let node = queue.pool.store.node(index);
        let (value, _) = unsafe { front.token.borrow_mut(&node.cell).value.assume_init_read() };
        node.release(
            queue,
            index,
            credit::Lane::new(queue).account(),
            front.token,
        );
        value
    }

    pub fn restore(self) {
        let mut front = ManuallyDrop::new(self);
        let queue = front.queue;
        let index = front.index;
        let links = &queue.state().links;
        let previous = links.head();
        let cell = front.token.borrow_mut(&queue.pool.store.node(index).cell);
        cell.next = previous;
        cell.occupied = true;
        unsafe { ends::Cell::push_front(depot::raw::Proof::new((links, index, previous))) };
    }
}

impl<T> Drop for Front<'_, '_, '_, T> {
    fn drop(&mut self) {
        let node = self.queue.pool.store.node(self.index);
        unsafe { self.token.borrow_mut(&node.cell).value.assume_init_drop() };
        node.release(
            self.queue,
            self.index,
            credit::Lane::new(self.queue).account(),
            self.token,
        );
    }
}

impl<'queue, 'd, T> Queue<'queue, 'd, T, (), Local, demand::Fallible, ()> {
    pub fn front<'a>(self, token: &'a region::Token<region::Identity<'d>>) -> Option<&'a T>
    where
        'queue: 'a,
    {
        let index = self.state().links.head()?;
        let cell = token.borrow(&self.pool.store.node(index).cell);
        Some(unsafe { &cell.value.assume_init_ref().0 })
    }

    pub fn take_front<'token>(
        self,
        token: &'token mut region::Token<region::Identity<'d>>,
    ) -> Option<Front<'queue, 'token, 'd, T>> {
        let links = &self.state().links;
        let index = links.head()?;
        let cell = token.borrow_mut(&self.pool.store.node(index).cell);
        cell.occupied = false;
        unsafe { depot::raw::EndsPop::advance(links, cell.next) };
        Some(Front {
            queue: self,
            index,
            token,
        })
    }
}
