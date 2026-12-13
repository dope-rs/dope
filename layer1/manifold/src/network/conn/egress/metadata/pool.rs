use dope_core::driver::{
    self,
    route::Identity,
    schedule::{maint, ready::Stale},
};
use dope_core::io::transfer;
use dope_net::link::egress::Geometry;
use o3::{
    base::cell::region,
    depot::arena::linked::row::{self, Reservation as _},
};

use crate::network::{
    Shared,
    conn::{
        Columns,
        egress::{
            credit::{self, Ready},
            metadata::Queue,
            reserve::demand,
        },
        pool,
    },
};

type Token<'d> = region::Token<region::Identity<'d>>;

pub(crate) struct Pool<'d, ID: Identity, T, K: Copy, D: demand::Mode, O> {
    pub(crate) columns: Shared<'d, ID, Columns<'d, T, K, D, O>>,
    pub(crate) driver: driver::Reference<'d>,
}

impl<'d, ID: Identity, T, K: Copy, D: demand::Mode, O> Pool<'d, ID, T, K, D, O> {
    pub(crate) fn bind_mut(
        &mut self,
        key: pool::Key<'d, ID>,
    ) -> (&mut O, Queue<'_, 'd, T, K, Ready<'d>, D>) {
        let (state, row) = self.columns.row(key.physical()).split();
        (state, Queue { row })
    }

    pub(crate) fn queue(&self, key: pool::Key<'d, ID>) -> Queue<'_, 'd, T, K, Ready<'d>, D> {
        Queue {
            row: self.columns.lane(key.physical()),
        }
    }

    pub(crate) fn has_work(&self) -> bool {
        self.columns.get().book().is_pending()
    }

    pub(crate) fn maintain(&self, token: &mut Token<'d>, work: maint::Work<'_, 'd>) {
        while self.has_work() {
            let Some(_permit) = work.permit() else { return };
            let Some(waiter) = self.columns.get().book().pick(token) else {
                return;
            };
            let woke = self.driver.ready().try_activate(waiter.key());
            match waiter.commit(woke) {
                Ok(()) | Err(Stale) => {}
            }
        }
    }
}

pub(crate) struct Taken<'q, 'd, T, K: Copy, M: credit::Access<'d>, D>(
    pub(crate) row::One<'q, 'd, T, M::Tag<K>, transfer::NonZero, M::Book, D>,
);

impl<'q, 'd, T, K: Copy, M: credit::Access<'d>, D> Taken<'q, 'd, T, K, M, D> {
    pub(crate) fn post<'t>(
        self,
        token: &'t mut Token<'d>,
        body: T,
        tag: K,
        geometry: Geometry,
    ) -> row::Posted<'q, 't, 'd, T, M::Tag<K>, transfer::NonZero, M::Book, D> {
        self.0.post(token, body, M::tag(tag), geometry.wire())
    }

    pub(crate) fn commit(self, token: &mut Token<'d>, body: T, tag: K, geometry: Geometry) {
        self.0.commit(token, body, M::tag(tag), geometry.wire());
    }

    pub(crate) fn rollback(self, token: &mut Token<'d>) {
        self.0.rollback(token);
    }
}
