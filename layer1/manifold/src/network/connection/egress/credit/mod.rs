use dope_core::driver;
use o3::{
    base::cell::region,
    mem::{credit::fair, raw},
};

pub(in crate) use amount::Amount;
pub(in crate) use sealed::Lane;
use demand::Demand;
pub(in crate) use ready::Ready;
pub(in crate) use stored::{Prefix, Stored};

use dope_net::link::egress;
use dope_net::link::egress::create;
use crate::network::connection::egress::{credit, metadata};
use dope_net::link::egress::data::position;
use crate::network::connection::egress::metadata::{arena, lane};
use crate::network::connection::egress::reserve::{Entries, demand as reservation};

mod amount;
mod demand;
mod ready;
mod stored;
mod wait;

pub trait Access<'d>: sealed::Access<'d> {}

impl<'d, M: sealed::Access<'d>> Access<'d> for M {}

mod sealed {
    use super::{Pool, Ready, credit, egress, metadata, position, region, reservation};

    pub struct Lane<'a, 'd, M> {
        pub(in crate) pool: &'a Pool<'d, M>,
        pub(in crate) index: dope_net::link::egress::lane::Lane,
    }

    pub trait Access<'d>: Sized {
        fn try_acquire<T, K: Copy, D: reservation::Mode, P: position::State>(
            &self,
            token: &mut region::Token<region::Identity<'d>>,
            queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
            amount: credit::Amount,
        ) -> Result<(), egress::Admission>;

        fn released(
            &self,
            token: &mut region::Token<region::Identity<'d>>,
            lane: Lane<'_, 'd, Self>,
        );
    }

    impl<'d> Access<'d> for metadata::Local {
        fn try_acquire<T, K: Copy, D: reservation::Mode, P: position::State>(
            &self,
            _: &mut region::Token<region::Identity<'d>>,
            queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
            amount: credit::Amount,
        ) -> Result<(), egress::Admission>
        {
            Lane::new(queue).account().try_acquire(amount).map_err(|cause| {
                egress::Admission::Credit {
                    lane: queue.lane,
                    requested: egress::Credit::new(amount.entries(), amount.resident()),
                    cause,
                }
            })
        }

        fn released(
            &self,
            _: &mut region::Token<region::Identity<'d>>,
            _: Lane<'_, 'd, Self>,
        ) {}
    }

    impl<'d> Access<'d> for Ready<'d> {
        fn try_acquire<T, K: Copy, D: reservation::Mode, P: position::State>(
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

        fn released(
            &self,
            token: &mut region::Token<region::Identity<'d>>,
            lane: Lane<'_, 'd, Self>,
        ) {
            let wait = token.borrow_mut(&self.wait);
            wait.refresh(lane);
            self.pending.set(wait.has_waiting());
        }
    }

}

pub(in crate) struct Pool<'d, M = metadata::Local> {
    pub(in crate) store: arena::Store<'d>,
    pub(in crate) mode: M,
}

impl<'d, M> Copy for Lane<'_, 'd, M> {}
impl<'d, M> Clone for Lane<'_, 'd, M> {
    fn clone(&self) -> Self { *self }
}

impl<'a, 'd, M> Lane<'a, 'd, M> {
    pub(in crate) fn new<T, K: Copy, D: reservation::Mode, P: position::State>(
        queue: metadata::Queue<'a, 'd, T, K, M, D, P>,
    ) -> Self
    {
        Self { pool: &queue.pool.credit, index: queue.lane }
    }

    pub(in crate) fn account(self) -> Account<'a, 'd>
    {
        let store = &self.pool.store;
        let state = unsafe { store.lanes.get_unchecked(self.index.index().into_usize()) };
        Account { store, state }
    }

    pub(in crate) fn released(self, token: &mut region::Token<region::Identity<'d>>)
    where M: Access<'d>,
    {
        self.pool.mode.released(token, self);
    }
}

#[derive(Clone, Copy)]
pub(in crate) struct Account<'a, 'd> {
    pub(in crate) store: &'a arena::Store<'d>,
    pub(in crate) state: &'a lane::Lane<'d>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate) struct Queued {
    entries: Entries,
    resident: egress::Resident,
}

impl Queued {
    pub(in crate) const fn new(entries: Entries, resident: egress::Resident) -> Self {
        Self { entries, resident }
    }

    pub(in crate) const fn one(resident: egress::Resident) -> Self {
        Self { entries: Entries::One, resident }
    }

    pub(in crate) const fn amount(self) -> Amount {
        Amount::new(self.entries.into_credit(), self.resident)
    }
}

impl<'d, M> Lane<'_, 'd, M> {
    const fn index(self) -> dope_net::link::egress::lane::Lane { self.index }

    fn is_covered(self, demand: Demand<2>) -> bool
    {
        demand.fits(Amount::from_raw(self.pool.store.shared.get()))
    }
}

impl<'d> Lane<'_, 'd, Ready<'d>> {
    pub(in crate) fn cancel(self, token: &mut region::Token<region::Identity<'d>>) {
        self.pool.mode.cancel(token, self);
    }
}

impl<'a, 'd> Account<'a, 'd> {
    pub(in crate) fn state(self) -> &'a lane::Lane<'d> { self.state }

    fn try_acquire(self, amount: Amount) -> Result<(), fair::Cause<u32, 2>> {
        raw::try_acquire::<true, 2, _, _, fair::Cause<u32, 2>>(
            &self.state.held, &self.store.shared, &self.state.reserve, amount,
        )
    }

    fn demand(self, amount: Amount) -> Demand {
        Demand::from_raw(raw::demand(&self.state.held, &self.state.reserve, amount))
    }

    unsafe fn acquire(self, amount: Amount) {
        unsafe {
            raw::acquire_raw(&self.state.held, &self.store.shared, &self.state.reserve, amount)
        };
    }

    pub(in crate) unsafe fn release(self, amount: Amount) {
        unsafe {
            raw::release_raw(&self.state.held, &self.store.shared, &self.state.reserve, amount)
        };
    }

    pub(in crate) fn fits(self, amount: Amount) -> bool {
        let amount = amount.raw();
        let shared = self.store.config.shared_limit();
        (0..2).all(|axis| amount[axis] <= shared[axis] + self.state.reserve[axis])
    }

    pub(in crate) fn can_charge(self, amount: Amount) -> bool {
        raw::try_acquire::<false, 2, _, _, ()>(
            &self.state.held, &self.store.shared, &self.state.reserve, amount,
        ).is_ok()
    }
}

impl<'d> Pool<'d, Ready<'d>> {
    pub(in crate) fn has_work(&self) -> bool { self.mode.pending.get() }

    pub(in crate) fn try_driver(
        token: &region::Token<region::Identity<'d>>,
        store: arena::Store<'d>,
        owner: driver::Reference<'d>,
    ) -> Result<Self, create::Error> {
        let mode = Ready::try_new(token, owner, store.count)?;
        Ok(Self { store, mode })
    }
}
