use dope_core::driver;
use dope_net::link::egress::Entries;
use o3::{alloc, base::cell::region};

use crate::network::conn::egress::metadata::arena;
use crate::network::conn::egress::reserve::demand;
use crate::network::conn::egress::{credit, metadata};
use dope_net::link::egress::create;
use dope_net::link::egress::data::position;

pub(crate) mod store;

pub(crate) struct Pool<
    'd,
    T,
    K: Copy,
    M = metadata::Local,
    D: demand::Mode = demand::Fallible,
    P: position::State = (),
> {
    pub(crate) store: store::Slab<'d, T, K, P>,
    pub(crate) credit: credit::Pool<'d, M>,
    pub(crate) mode: D,
}

impl<'d, T, K: Copy> Pool<'d, T, K> {
    pub(crate) fn try_new(
        token: &region::Token<region::Identity<'d>>,
        store: arena::Store<'d>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            store: store::Slab::try_new(token, store.config.entries())?,
            credit: credit::Pool {
                store: store,
                mode: metadata::Local,
            },
            mode: demand::Fallible,
        })
    }
}

impl<'d, T, K: Copy, D: demand::Mode, P: position::State> Pool<'d, T, K, credit::Ready<'d>, D, P> {
    pub(crate) fn try_driver(
        token: &region::Token<region::Identity<'d>>,
        mode: D,
        store: arena::Store<'d>,
        owner: driver::Reference<'d>,
    ) -> Result<Self, create::Error> {
        Ok(Self {
            store: store::Slab::try_new(token, store.config.entries())
                .map_err(create::Error::Allocation)?,
            credit: credit::Pool::try_driver(token, store, owner)?,
            mode,
        })
    }
}

impl<'d, T, K: Copy, M, D: demand::Mode, P: position::State> Drop for Pool<'d, T, K, M, D, P> {
    fn drop(&mut self) {
        let Self { store, credit, .. } = self;
        for node in &mut store.nodes {
            let cell = node.cell.get_mut();
            if !cell.occupied {
                continue;
            }
            cell.occupied = false;
            let stored = unsafe { cell.entry.assume_init_ref() };
            let account = credit::Lane {
                pool: &*credit,
                index: stored.lane,
            }
            .account();
            unsafe {
                account.release(credit::Amount::new(Entries::new(1), stored.resident));
                cell.value.assume_init_drop();
            }
        }
    }
}
