use crate::driver::{
    self,
    schedule::ready::{self, Key, Retained},
};
use std::mem;

#[derive(Clone, Copy)]
pub struct Address<'d> {
    pub(in crate::driver::schedule::ready) driver: driver::Reference<'d>,
    pub(in crate::driver::schedule::ready) key: Retained<'d>,
}

impl PartialEq<Address<'_>> for Address<'_> {
    fn eq(&self, other: &Address<'_>) -> bool {
        self.belongs_to(other.driver) && self.key.raw() == other.key.raw()
    }
}

impl Eq for Address<'_> {}

impl<'d> Address<'d> {
    pub(in crate::driver::schedule::ready) fn new(
        driver: driver::Reference<'d>,
        key: Key<'d>,
    ) -> Self {
        Self {
            driver,
            key: Retained(key),
        }
    }

    pub fn wake(self) {
        self.driver.ready().activate(self.key.0);
    }

    pub(in crate::driver::schedule::ready) fn belongs_to(
        self,
        driver: driver::Reference<'_>,
    ) -> bool {
        self.driver.is_same(driver)
    }

    pub const fn key(&self) -> &Retained<'d> {
        &self.key
    }

    pub(in crate::driver::schedule::ready) fn retarget(self, key: Key<'d>) -> Self {
        Self::new(self.driver, key)
    }
}

impl<'d> From<ready::Target<'d>> for Address<'d> {
    fn from(target: ready::Target<'d>) -> Self {
        target.address
    }
}

const _: () = {
    assert!(mem::size_of::<Address<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<Address<'static>>>() == mem::size_of::<Address<'static>>());
};
