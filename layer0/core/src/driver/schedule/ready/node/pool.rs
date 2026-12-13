use o3::mem::Return;
use std::{mem, num};

use crate::{
    driver,
    driver::schedule::{
        ready,
        ready::node::{
            self, binding,
            topology::{self, local},
        },
    },
};

pub struct Chain<'d> {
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

impl<'d> Chain<'d> {
    pub fn try_take(
        parent: node::Parent<'d>,
        count: num::NonZero<usize>,
    ) -> Result<Self, node::Error> {
        let driver = parent.driver();
        let entries = &driver.ready().arena().entries;
        let chain = entries.pool.try_take(&entries.slots, count)?;
        Ok(Self { driver, chain })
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

    fn waker(&self, key: ready::Key<'d>) -> node::Parent<'d> {
        node::Parent(ready::Address::new(self.driver, key))
    }

    pub fn target(&self, child: &binding::Child<'d>) -> node::Parent<'d> {
        self.waker(child.0.key())
    }

    pub fn resume<I: local::Index>(
        &self,
        wake: topology::Wake<'d, I>,
        child: &binding::Child<'d>,
    ) -> Option<node::Parent<'d>> {
        Some(self.waker(wake.identify(&child.0)?))
    }
}

#[must_use = "a renewed node must be returned"]
pub struct Credit<'d>(pub(super) ready::ReservedKey<'d>);

impl<'d> Return for &Chain<'d> {
    type Item = Credit<'d>;

    fn return_item(self, credit: Self::Item) {
        let entries = &self.driver.ready().arena().entries;
        self.chain.restore(&entries.slots, credit.0);
    }
}

impl Drop for Chain<'_> {
    fn drop(&mut self) {
        let entries = &self.driver.ready().arena().entries;
        entries.pool.restore(&entries.slots, &self.chain);
    }
}

const _: () = assert!(mem::size_of::<Chain<'static>>() == 3 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<Root<'static>>() == mem::size_of::<usize>());
