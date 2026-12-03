use std::{cell, task};

use dope_core::driver::{self, schedule::ready};
use dope_net::link::egress::{self, create, data::position, lane};
use o3::base::cell::region;

use crate::network::conn::egress::{
    credit::{self, Access, Account, Lane},
    metadata,
    reserve::demand::Mode,
};

pub struct Ready<'d> {
    pub(super) owner: driver::Reference<'d>,
    pub(super) wait: region::Value<region::Identity<'d>, credit::Queue<'d>>,
    pub(super) pending: cell::Cell<bool>,
}

impl<'d> Ready<'d> {
    pub(super) fn try_new(
        token: &region::Token<region::Identity<'d>>,
        owner: driver::Reference<'d>,
        lanes: lane::LaneCount,
    ) -> Result<Self, create::Error> {
        Ok(Self {
            owner,
            wait: token.bind(credit::Queue::try_new(lanes)?),
            pending: cell::Cell::new(false),
        })
    }

    pub(super) fn cancel(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        lane: credit::Lane<'_, 'd, Self>,
    ) {
        let wait = token.borrow_mut(&self.wait);
        if let credit::Cancelled::Busy = wait.cancel(lane) {
            self.pending.set(wait.has_waiting());
        }
    }

    pub(in crate) fn poll<T, K: Copy, D: Mode, P: position::State>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        queued: credit::Queued,
        target: ready::Target<'d>,
    ) -> task::Poll<Result<(), egress::Tickets>>
    {
        let lane = credit::Lane::new(queue);
        let key = target.key();
        let wait = token.borrow_mut(&self.wait);
        let state = wait.resume(lane, key, queued);
        if !matches!(state, Ok(credit::Resume::Waiting)) {
            self.pending.set(wait.has_waiting());
        }
        match state? {
            credit::Resume::Waiting | credit::Resume::Queued => task::Poll::Pending,
            credit::Resume::Granted => task::Poll::Ready(Ok(())),
        }
    }
}

impl<'d> Access<'d> for Ready<'d> {
    fn try_acquire<T, K: Copy, D: Mode, P: position::State>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        amount: credit::Amount,
    ) -> Result<(), egress::Admission>
    {
        let lane = Lane::new(queue);
        let index = lane.index;
        let wait = token.borrow(&self.wait);
        if wait.is_busy(lane) {
            return Err(egress::Admission::Busy {
                lane: index,
                requested: egress::Credit::new(amount.entries(), amount.resident()),
            });
        }
        let account = lane.account();
        if wait.has_waiting() {
            let demand = account.demand(amount);
            if demand != credit::Demand::ZERO {
                return Err(egress::Admission::Queued {
                    lane: index,
                    requested: egress::Credit::new(amount.entries(), amount.resident()),
                    demand: egress::Credit::new(demand.entries(), demand.resident()),
                });
            }
            unsafe { account.acquire(amount) };
            return Ok(());
        }
        account.try_acquire(amount).map_err(|cause| egress::Admission::Credit {
            lane: index,
            requested: egress::Credit::new(amount.entries(), amount.resident()),
            cause,
        })
    }

    fn refund(
        token: &mut region::Token<region::Identity<'d>>,
        lane: Lane<'_, 'd, Self>,
        account: Account<'_, 'd>,
        amount: credit::Amount,
    ) {
        unsafe { account.release(amount) };
        let mode = &lane.pool.mode;
        let wait = token.borrow_mut(&mode.wait);
        wait.refresh(lane, account);
        mode.pending.set(wait.has_waiting());
    }
}
