use dope_core::driver;
use o3::{alloc, base::cell::region};

use dope_net::link::egress::create;
use crate::network::connection::egress::{credit, metadata};
use dope_net::link::egress::data::position;
use crate::network::connection::egress::metadata::arena;
use crate::network::connection::egress::reserve::demand;

pub(in crate) mod store;

pub(in crate) struct Pool<'d, T, K: Copy, M = metadata::Local, D: demand::Mode = demand::Fallible, P: position::State = ()>
{
    pub(in crate) store: store::Slab<'d, T, K, P>,
    pub(in crate) credit: credit::Pool<'d, M>,
    pub(in crate) mode: D,
}

impl<'d, T, K: Copy> Pool<'d, T, K> {
    pub(in crate) fn try_new(
        token: &region::Token<region::Identity<'d>>,
        accounting: arena::Store<'d>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            store: store::Slab::try_new(token, accounting.config.entries())?,
            credit: credit::Pool { store: accounting, mode: metadata::Local },
            mode: demand::Fallible,
        })
    }
}

impl<'d, T, K: Copy, D: demand::Mode, P: position::State>
    Pool<'d, T, K, credit::Ready<'d>, D, P>
{
    pub(in crate) fn try_driver(
        token: &region::Token<region::Identity<'d>>,
        mode: D,
        accounting: arena::Store<'d>,
        owner: driver::Reference<'d>,
    ) -> Result<Self, create::Error> {
        Ok(Self {
            store: store::Slab::try_new(token, accounting.config.entries())
                .map_err(create::Error::Allocation)?,
            credit: credit::Pool::try_driver(token, accounting, owner)?,
            mode,
        })
    }
}

impl<'d, T, K: Copy, M,
    D: demand::Mode, P: position::State> Pool<'d, T, K, M, D, P>
{
    pub(in crate) fn drop_values(&mut self) {
        let Self { store, credit, .. } = self;
        for node in &mut store.nodes {
            let cell = node.cell.get_mut();
            if !cell.occupied {
                continue;
            }
            cell.occupied = false;
            let stored = unsafe { cell.entry.assume_init_ref() };
            let account = credit::Lane { pool: &*credit, index: stored.lane }.account();
            unsafe {
                account.release(credit::Amount::new(dope_net::link::egress::Entries::new(1), stored.resident));
                cell.value.assume_init_drop();
            }
        }
    }
}
impl<'d, T, K: Copy, M,
    D: demand::Mode, P: position::State> Drop for Pool<'d, T, K, M, D, P>
{
    fn drop(&mut self) {
        self.drop_values();
    }
}

