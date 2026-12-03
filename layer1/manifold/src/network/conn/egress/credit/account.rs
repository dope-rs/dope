use o3::mem::{self, credit::fair};

use crate::network::conn::egress::{
    credit::{Amount, demand::Demand},
    metadata::{arena, lane},
};

#[derive(Clone, Copy)]
pub struct Account<'a, 'd> {
    pub(in crate) store: &'a arena::Store<'d>,
    pub(in crate) state: &'a lane::Lane<'d>,
}

impl<'a, 'd> Account<'a, 'd> {
    pub(in crate) fn state(self) -> &'a lane::Lane<'d> { self.state }

    pub(super) fn try_acquire(self, amount: Amount) -> Result<(), fair::Cause<u32, 2>> {
        mem::raw::Amount::try_acquire::<true>(amount, &self.state.held, &self.store.shared, &self.state.reserve)
    }

    pub(super) fn demand(self, amount: Amount) -> Demand {
        Demand::from_raw(mem::raw::Amount::demand(amount, &self.state.held, &self.state.reserve))
    }

    pub(super) unsafe fn acquire(self, amount: Amount) {
        unsafe {
            mem::raw::Amount::acquire(amount, &self.state.held, &self.store.shared, &self.state.reserve)
        };
    }

    pub(in crate) unsafe fn release(self, amount: Amount) {
        unsafe {
            mem::raw::Amount::release(amount, &self.state.held, &self.store.shared, &self.state.reserve)
        };
    }

    pub(in crate) fn fits(self, amount: Amount) -> bool {
        let amount = amount.raw();
        let shared = self.store.config.shared_limit();
        (0..2).all(|axis| amount[axis] <= shared[axis] + self.state.reserve[axis])
    }

    pub(in crate) fn can_charge(self, amount: Amount) -> bool {
        mem::raw::Amount::try_acquire::<false>(amount, &self.state.held, &self.store.shared, &self.state.reserve).is_ok()
    }
}
