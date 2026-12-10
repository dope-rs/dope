use dope_core::driver::{self, schedule::maint};
use dope_net::link::egress::{self, create};
use o3::base::cell::region;

use crate::network::conn::egress::{
    metadata::{self, arena},
    reserve::Entries,
};

pub(crate) use amount::Amount;
pub(crate) use sealed::account::Account;
pub use sealed::lane::Access;
pub(crate) use sealed::lane::Lane;
pub use sealed::queue::{Charged, Ready};

mod amount;
mod demand;
mod sealed;
mod tree;

pub(crate) struct Pool<'d, M = metadata::Local> {
    pub(crate) store: arena::Store<'d>,
    pub(crate) mode: M,
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(crate) struct Queued(Amount);

impl Queued {
    pub(crate) const fn new(entries: Entries, resident: egress::Resident) -> Self {
        Self(Amount::new(entries.into_credit(), resident))
    }

    pub(crate) const fn one(resident: egress::Resident) -> Self {
        Self::new(Entries::One, resident)
    }

    pub(crate) const fn amount(self) -> Amount {
        self.0
    }
}

impl<'d> Pool<'d, Ready<'d>> {
    pub(crate) fn has_work(&self) -> bool {
        self.mode.pending.get()
    }

    pub(crate) fn try_driver(
        token: &region::Token<region::Identity<'d>>,
        store: arena::Store<'d>,
        owner: driver::Reference<'d>,
    ) -> Result<Self, create::Error> {
        let mode = Ready::try_new(token, owner, store.count)?;
        Ok(Self { store, mode })
    }

    pub(crate) fn maintain(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        work: maint::Work<'_, 'd>,
    ) {
        while self.has_work() {
            let Some(_permit) = work.permit() else { return };
            let wait = token.borrow_mut(&self.mode.wait);
            wait.activate(self);
        }
    }
}
