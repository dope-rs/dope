use dope_net::link::egress::{self, lane};
use o3::mem;

use crate::network::conn::egress::{
    credit::{Amount, demand::Demand},
    metadata::{arena, lane::Lane},
};

#[derive(Clone, Copy)]
pub struct Account<'a, 'd> {
    pub(super) store: &'a arena::Store<'d>,
    pub(super) state: &'a Lane<'d>,
}

impl<'a, 'd> Account<'a, 'd> {
    pub(crate) fn state(self) -> &'a Lane<'d> {
        self.state
    }

    pub(super) fn try_acquire(
        self,
        lane: lane::Lane,
        amount: Amount,
    ) -> Result<(), egress::Admission> {
        mem::raw::Amount::try_acquire::<true>(
            amount.components(),
            &self.state.held,
            &self.store.shared,
            &self.state.reserve,
        )
        .map_err(|cause| egress::Admission::Credit {
            lane,
            requested: amount.into(),
            cause,
        })
    }

    pub(in crate::network::conn::egress::credit) fn demand(self, amount: Amount) -> Demand {
        Demand::from_raw(mem::raw::Amount::demand(
            amount.components(),
            &self.state.held,
            &self.state.reserve,
        ))
    }

    pub(in crate::network::conn::egress::credit) unsafe fn acquire(self, amount: Amount) {
        unsafe {
            mem::raw::Amount::acquire(
                amount.components(),
                &self.state.held,
                &self.store.shared,
                &self.state.reserve,
            )
        };
    }

    pub(crate) unsafe fn release(self, amount: Amount) {
        unsafe {
            mem::raw::Amount::release(
                amount.components(),
                &self.state.held,
                &self.store.shared,
                &self.state.reserve,
            )
        };
    }

    pub(crate) fn fits(self, amount: Amount) -> bool {
        let amount = amount.components();
        let shared = self.store.config.shared_limit();
        (0..2).all(|axis| amount[axis] <= shared[axis] + self.state.reserve[axis])
    }

    pub(crate) fn can_charge(self, amount: Amount) -> bool {
        mem::raw::Amount::try_acquire::<false>(
            amount.components(),
            &self.state.held,
            &self.store.shared,
            &self.state.reserve,
        )
        .is_ok()
    }
}
