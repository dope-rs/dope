use std::{cell, task};

use dope_core::driver::{
    self,
    schedule::{maint, ready},
};
use dope_net::link::egress::{self, create, data::position, lane::Capacity};
use o3::base::cell::region;

use crate::network::conn::egress::{
    metadata::{self, arena},
    reserve::{Entries, demand::Mode},
};

pub(crate) use amount::Amount;
pub(crate) use sealed::account::Account;
pub use sealed::lane::Access;
pub(crate) use sealed::lane::Lane;
use sealed::queue::{Queue, Resume};

mod amount;
mod demand;
mod sealed;
mod tree;

pub(crate) struct Pool<'d, M = metadata::Local> {
    pub(crate) store: arena::Store<'d>,
    pub(crate) mode: M,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct Queued {
    entries: Entries,
    resident: egress::Resident,
}

impl Queued {
    pub(crate) const fn new(entries: Entries, resident: egress::Resident) -> Self {
        Self { entries, resident }
    }

    pub(crate) const fn one(resident: egress::Resident) -> Self {
        Self {
            entries: Entries::One,
            resident,
        }
    }

    pub(crate) const fn amount(self) -> Amount {
        Amount::new(self.entries.into_credit(), self.resident)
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

pub struct Ready<'d> {
    owner: driver::Reference<'d>,
    wait: region::Value<region::Identity<'d>, Queue<'d>>,
    pending: cell::Cell<bool>,
}

impl<'d> Ready<'d> {
    fn try_new(
        token: &region::Token<region::Identity<'d>>,
        owner: driver::Reference<'d>,
        lanes: Capacity,
    ) -> Result<Self, create::Error> {
        Ok(Self {
            owner,
            wait: token.bind(Queue::try_new(lanes)?),
            pending: cell::Cell::new(false),
        })
    }

    pub(crate) fn poll<T, K: Copy, D: Mode, P: position::State>(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        queue: metadata::Queue<'_, 'd, T, K, Self, D, P>,
        queued: Queued,
        target: ready::Target<'d>,
    ) -> task::Poll<Result<(), egress::Tickets>> {
        let lane = Lane::new(queue);
        let key = target.key();
        let wait = token.borrow_mut(&self.wait);
        let state = wait.resume(lane, key, queued);
        if !matches!(state, Ok(Resume::Waiting)) {
            self.pending.set(wait.has_waiting());
        }
        match state? {
            Resume::Waiting | Resume::Queued => task::Poll::Pending,
            Resume::Granted => task::Poll::Ready(Ok(())),
        }
    }
}
