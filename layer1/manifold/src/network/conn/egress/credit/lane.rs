use dope_net::link::egress::{data::position, lane};
use o3::base::cell::region;

use crate::network::conn::egress::{
    credit::{Account, Amount, Pool, Ready, demand::Demand},
    metadata,
    reserve::demand::Mode,
};

pub struct Lane<'a, 'd, M> {
    pub(crate) pool: &'a Pool<'d, M>,
    pub(crate) index: lane::Lane,
}

impl<'d, M> Copy for Lane<'_, 'd, M> {}
impl<'d, M> Clone for Lane<'_, 'd, M> {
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
        let state = unsafe { store.lanes.get_unchecked(self.index.index().into_usize()) };
        Account { store, state }
    }
}

impl<'d, M> Lane<'_, 'd, M> {
    pub(super) fn is_covered(self, demand: Demand<2>) -> bool {
        demand.fits(Amount::from_raw(self.pool.store.shared.get()))
    }
}

impl<'d> Lane<'_, 'd, Ready<'d>> {
    pub(crate) fn cancel(self, token: &mut region::Token<region::Identity<'d>>) {
        self.pool.mode.cancel(token, self);
    }
}
