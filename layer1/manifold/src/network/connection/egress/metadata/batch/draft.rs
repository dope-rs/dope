use std::{
    mem::{ManuallyDrop, MaybeUninit},
};

use o3::{base::cell::region, depot, depot::arena::linked::fifo::ends};

use crate::network::connection::egress;
use crate::network::connection::egress::{credit, metadata};
use dope_net::link::egress::data::position;
use crate::network::connection::egress::metadata::batch;
use crate::network::connection::egress::metadata::pool::store::index::Index;
use crate::network::connection::egress::reserve::demand;

pub struct Draft<'queue, 'token, 'd, T, M, P: position::State = ()>
where
    M: credit::Access<'d>,
{
    queue: metadata::Queue<'queue, 'd, T, (), M, demand::Fallible, P>,
    token: &'token mut region::Token<region::Identity<'d>>,
    links: ends::Exclusive<Option<Index<'d>>>,
    remaining: credit::Amount,
}

impl<'queue, 'token, 'd, T, M, P: position::State>
    Draft<'queue, 'token, 'd, T, M, P>
where
    M: credit::Access<'d>,
{
    pub(in crate::network::connection) fn try_new(
        queue: metadata::Queue<'queue, 'd, T, (), M, demand::Fallible, P>,
        token: &'token mut region::Token<region::Identity<'d>>,
        plan: batch::Plan,
    ) -> Result<Self, dope_net::link::egress::Admission> {
        let remaining = plan.amount();
        queue.pool.credit.mode.try_acquire(token, queue, remaining)?;
        Ok(Self { queue, token, links: ends::Exclusive::empty(), remaining })
    }

    pub fn try_push(&mut self, load: egress::NonEmpty<T>) -> Result<(), batch::Rejected<T>> {
        let geometry = load.geometry();
        let held = credit::Amount::new(dope_net::link::egress::Entries::new(1), geometry.resident());
        let rest = match self.remaining.checked_sub(held) {
            Ok(rest) => rest,
            Err(cause) => {
                let reason = dope_net::link::egress::Rejection::BatchCapacity {
                    requested: load.charge(),
                    remaining: dope_net::link::egress::Credit::new(
                        self.remaining.entries(), self.remaining.resident(),
                    ),
                    cause,
                };
                return Err(batch::Rejected { load, reason });
            }
        };
        let Some(index) = self.queue.pool.store.take_one(self.token) else {
            let reason = dope_net::link::egress::Rejection::Capacity {
                charge: load.charge(),
                cause: dope_net::link::egress::Admission::Storage {
                    lane: self.queue.lane,
                    requested: dope_net::link::egress::Credit::new(held.entries(), held.resident()),
                    available: dope_net::link::egress::Entries::new(0),
                },
            };
            return Err(batch::Rejected { load, reason });
        };
        self.remaining = rest;
        let previous = self.links.back();
        let node = self.queue.pool.store.node(index);
        let cell = self.token.borrow_mut(&node.cell);
        cell.value.write((load.into_inner(), MaybeUninit::new(())));
        unsafe { cell.initialize(geometry, self.queue.lane) };
        cell.occupied = true;
        if let Some(previous) = previous {
            self.queue.pool.store.set_next(self.token, previous, Some(index));
        }
        unsafe {
            ends::Exclusive::push_back(depot::raw::Proof::new((&mut self.links, index, previous)));
        }
        Ok(())
    }

    pub fn publish(self) -> Result<(), dope_net::link::egress::Credit> {
        if self.remaining != credit::Amount::ZERO {
            return Err(dope_net::link::egress::Credit::new(
                self.remaining.entries(), self.remaining.resident(),
            ));
        }
        let mut draft = ManuallyDrop::new(self);
        if let Some(first) = draft.links.head() {
            let queue = draft.queue;
            let lane = queue.state();
            let previous = lane.links.back();
            if let Some(previous) = previous {
                queue.pool.store.set_next(draft.token, previous, Some(first));
            }
            unsafe {
                ends::Cell::append(depot::raw::Proof::new((
                    &lane.links, Some(first), draft.links.back(), previous,
                )));
            }
        }
        Ok(())
    }

    fn discard_front(&mut self) -> Option<dope_net::link::egress::Resident> {
        let index = self.links.head()?;
        let node = self.queue.pool.store.node(index);
        let cell = self.token.borrow_mut(&node.cell);
        let next = cell.next;
        cell.occupied = false;
        unsafe { cell.value.assume_init_drop() };
        let resident = unsafe { cell.entry.assume_init_ref() }.resident;
        self.queue.pool.store.recycle_cell(cell, index);
        unsafe { depot::raw::EndsPop::advance(&mut self.links, next) };
        Some(resident)
    }
}

impl<'d, T, M, P: position::State> Drop for Draft<'_, '_, 'd, T, M, P>
where
    M: credit::Access<'d>,
{
    fn drop(&mut self) {
        let lane = credit::Lane::new(self.queue);
        let account = lane.account();
        if let Some(mut previous) = self.discard_front() {
            while let Some(resident) = self.discard_front() {
                unsafe {
                    account.release(credit::Amount::new(dope_net::link::egress::Entries::new(1), previous));
                }
                previous = resident;
            }
            unsafe { account.release(credit::Amount::new(dope_net::link::egress::Entries::new(1), previous)) };
        }
        unsafe { account.release(self.remaining) };
        lane.released(self.token);
    }
}
