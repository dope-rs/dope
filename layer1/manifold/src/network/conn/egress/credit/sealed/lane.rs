use dope_net::link::egress::{self, data::position, lane};
use o3::base::cell::region;

use crate::network::conn::egress::{
    credit::{Account, Amount, Pool, Ready, demand::Demand},
    metadata,
    reserve::demand::Mode,
};

pub struct Lane<'a, 'd, M> {
    pub(in crate::network::conn::egress::credit) pool: &'a Pool<'d, M>,
    pub(in crate::network::conn::egress::credit) index: lane::Lane,
}

impl<M> Copy for Lane<'_, '_, M> {}
impl<M> Clone for Lane<'_, '_, M> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, 'd, M> Lane<'a, 'd, M> {
    pub(crate) fn new<T, K: Copy, D: Mode, P: position::State>(
        queue: metadata::Queue<'a, 'd, T, K, M, D, P>,
    ) -> Self {
        Self {
            pool: &queue.pool.credit,
            index: queue.lane,
        }
    }

    pub(crate) fn account(self) -> Account<'a, 'd> {
        let store = &self.pool.store;
        // SAFETY: the queue binds the lane to this owner's fixed arena capacity.
        let state = unsafe { store.lanes.get_unchecked(self.index.index().into_usize()) };
        Account { store, state }
    }

    pub(in crate::network::conn::egress::credit) fn is_covered(self, demand: Demand<2>) -> bool {
        demand.fits(Amount::from_raw(self.pool.store.shared.get()))
    }
}

impl<'d> Lane<'_, 'd, Ready<'d>> {
    pub(crate) fn cancel(self, token: &mut region::Token<region::Identity<'d>>) {
        token.borrow_mut(&self.pool.mode.wait).cancel(self);
    }
}

pub trait Access<'d>: Sized {
    fn try_acquire<T, K: Copy, D: Mode, P: position::State>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        amount: Amount,
    ) -> Result<(), egress::Admission>;

    fn refund(
        token: &mut region::Token<region::Identity<'d>>,
        lane: Lane<'_, 'd, Self>,
        account: Account<'_, 'd>,
        amount: Amount,
    );
}

impl<'d> Access<'d> for metadata::Local {
    fn try_acquire<T, K: Copy, D: Mode, P: position::State>(
        &self,
        _: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        amount: Amount,
    ) -> Result<(), egress::Admission> {
        Lane::new(queue).account().try_acquire(queue.lane, amount)
    }

    fn refund(
        _: &mut region::Token<region::Identity<'d>>,
        _: Lane<'_, 'd, Self>,
        account: Account<'_, 'd>,
        amount: Amount,
    ) {
        unsafe { account.release(amount) };
    }
}

impl<'d> Access<'d> for Ready<'d> {
    fn try_acquire<T, K: Copy, D: Mode, P: position::State>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        amount: Amount,
    ) -> Result<(), egress::Admission> {
        let lane = Lane::new(queue);
        let index = lane.index;
        let wait = token.borrow(&self.wait);
        if wait.is_busy(lane) {
            return Err(egress::Admission::Busy {
                lane: index,
                requested: amount.into(),
            });
        }
        let account = lane.account();
        if wait.has_waiting() {
            let demand = account.demand(amount);
            if demand != Demand::ZERO {
                return Err(egress::Admission::Queued {
                    lane: index,
                    requested: amount.into(),
                    demand: egress::Credit::new(demand.entries(), demand.resident()),
                });
            }
            unsafe { account.acquire(amount) };
            return Ok(());
        }
        account.try_acquire(index, amount)
    }

    fn refund(
        token: &mut region::Token<region::Identity<'d>>,
        lane: Lane<'_, 'd, Self>,
        account: Account<'_, 'd>,
        amount: Amount,
    ) {
        unsafe { account.release(amount) };
        let mode = &lane.pool.mode;
        let wait = token.borrow_mut(&mode.wait);
        wait.refresh(lane, account);
        mode.pending.set(wait.has_waiting());
    }
}
