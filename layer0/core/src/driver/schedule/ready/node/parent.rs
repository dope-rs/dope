use crate::{
    driver,
    driver::schedule::{
        ready,
        ready::node::{self, binding},
    },
};

/// Reusable parent capability for one exact ready node.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Parent<'d>(pub(in crate::driver::schedule::ready::node) ready::Address<'d>);

impl<'d> Parent<'d> {
    pub fn wake(self) {
        self.0.wake();
    }

    #[doc(hidden)]
    pub fn belongs_to(self, driver: driver::Reference<'_>) -> bool {
        self.0.belongs_to(driver)
    }

    pub(in crate::driver::schedule::ready::node) fn driver(self) -> driver::Reference<'d> {
        self.0.driver
    }

    pub(in crate::driver::schedule::ready::node) fn key(self) -> ready::Key<'d> {
        self.0.key.0
    }

    pub(in crate::driver::schedule::ready::node) fn validate(
        self,
        max: usize,
    ) -> Result<(), node::Error> {
        let address = self.0;
        let driver = address.driver;
        let mut key = address.key.0;
        let mut hops = max;
        let access = ready::Access::new(&driver);

        loop {
            match driver.ready().arena().node_parent(access, key) {
                ready::NodeParent::Root => return Ok(()),
                ready::NodeParent::Node(parent) => {
                    if hops == 0 {
                        return Err(node::Error::WakeHopCeiling {
                            minimum: max + 1,
                            maximum: max,
                        });
                    }
                    hops -= 1;
                    key = parent;
                }
                ready::NodeParent::Stale => return Err(node::Error::ParentStale),
            }
        }
    }

    /// Admits one exact child after validating the complete wake chain and capacity.
    pub fn try_admit(self) -> Result<binding::Admission<'d>, node::Error> {
        self.validate(node::MAX_WAKE_HOPS - 1)?;
        let arena = self.0.driver.ready().arena();
        let child = arena.entries.pool.try_node(&arena.entries.slots)?;
        Ok(binding::Admission::new(self, child))
    }

    pub(in crate::driver::schedule::ready) fn return_lease(
        self,
        held: ready::ReservedKey<'d>,
        chain: &ready::Chain,
    ) {
        let entries = &self.0.driver.ready().arena().entries;
        chain.restore(&entries.slots, held);
    }

    pub(in crate::driver::schedule::ready) fn retarget(self, key: ready::Key<'d>) -> Self {
        Self(self.0.retarget(key))
    }
}

impl<'d> From<ready::Target<'d>> for Parent<'d> {
    fn from(target: ready::Target<'d>) -> Self {
        Self(target.address)
    }
}

impl<'d> AsRef<ready::Address<'d>> for Parent<'d> {
    fn as_ref(&self) -> &ready::Address<'d> {
        &self.0
    }
}

const _: () = {
    assert!(std::mem::size_of::<Parent<'static>>() == 2 * std::mem::size_of::<usize>());
};
