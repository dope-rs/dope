use o3::mem::{Lease, Return};
use std::{mem, num};

use crate::{
    driver,
    driver::schedule::{
        ready,
        ready::node::{self, binding},
    },
};

/// A driver-scoped lease of `N` node admissions without a stored parent.
#[doc(hidden)]
pub struct Pool<'d, const N: usize> {
    driver: driver::Reference<'d>,
    chain: ready::Chain,
}

/// One parent key proven to belong to a pool's driver and wake-hop ceiling.
#[doc(hidden)]
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Root<'d>(ready::Key<'d>);

/// Lifetime-free identity of one exact node root generation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct RootId(u64);

impl<'d> Root<'d> {
    pub fn try_new(parent: node::Parent<'d>) -> Result<Self, node::Error> {
        parent.validate(node::MAX_WAKE_HOPS - 1)?;
        Ok(Self(parent.key()))
    }

    pub fn id(self) -> RootId {
        RootId(self.0.raw().packed())
    }
}

impl<'d, const N: usize> Pool<'d, N> {
    pub fn try_new(parent: node::Parent<'d>) -> Result<Self, node::Error> {
        let Some(count) = num::NonZero::<usize>::new(N) else {
            return Err(node::Error::Capacity {
                requested: num::NonZero::<usize>::MIN,
                available: 0,
            });
        };
        let driver = parent.driver();
        let entries = &driver.ready().arena().entries;
        let chain = entries.pool.try_take(&entries.slots, count)?;
        Ok(Self { driver, chain })
    }

    pub fn try_rooted(parent: node::Parent<'d>) -> Result<(Self, Root<'d>), node::Error> {
        let root = Root::try_new(parent)?;
        Ok((Self::try_new(parent)?, root))
    }

    pub fn parent(&self, root: Root<'d>) -> node::Parent<'d> {
        self.waker(root.0)
    }

    pub fn try_admit<'lease>(
        &'lease self,
        root: Root<'d>,
    ) -> Result<binding::Lease<'lease, 'd>, node::Error> {
        let entries = &self.driver.ready().arena().entries;
        let Some((child, chain)) = self.chain.try_claim(&entries.slots) else {
            return Err(node::Error::Capacity {
                requested: num::NonZero::<usize>::MIN,
                available: 0,
            });
        };
        Ok(binding::Lease::new(self.parent(root), child, chain))
    }

    pub(super) fn waker(&self, key: ready::Key<'d>) -> node::Parent<'d> {
        node::Parent(ready::Address::new(self.driver, key))
    }

    pub(super) fn reclaim(&self, key: ready::NodeKey<'d>) -> node::Reclaim<'_, 'd, N> {
        let arena = self.driver.ready().arena();
        match arena.reclaim_node(key) {
            ready::Renewal::Reusable(child) => {
                node::Reclaim::Reusable(Lease::new(Credit { pool: self, child }, ()))
            }
            ready::Renewal::Retired => node::Reclaim::Retired,
        }
    }
}

pub struct Credit<'a, 'd, const N: usize> {
    pool: &'a Pool<'d, N>,
    child: ready::ReservedKey<'d>,
}

impl<const N: usize> Return for Credit<'_, '_, N> {
    type Item = ();

    fn return_item(self, (): ()) {
        let slots = &self.pool.driver.ready().arena().entries.slots;
        self.pool.chain.restore(slots, self.child);
    }
}

impl<const N: usize> Drop for Pool<'_, N> {
    fn drop(&mut self) {
        let entries = &self.driver.ready().arena().entries;
        entries.pool.restore(&entries.slots, &self.chain);
    }
}

const _: () = assert!(mem::size_of::<Pool<'static, 0>>() == 3 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Pool<'static, 4096>>() == mem::size_of::<Pool<'static, 0>>());
const _: () = assert!(mem::size_of::<Root<'static>>() == mem::size_of::<usize>());
