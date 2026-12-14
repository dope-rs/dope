use std::{hash, mem};

use crate::network::{MAX, Physical, conn::pool};
use dope_core::driver::{
    self,
    route::{self, Identity, KeyTag, indices, kind::Class, table},
};
use o3::{
    base::num::{Epoch, bounded},
    depot::queue::indexed::lanes::entry,
};

#[derive(Clone, Copy, Debug)]
pub struct Key<'d, ID: Identity> {
    space: route::Space<'d, ID>,
    physical: Physical<'d, ID>,
    epoch: Epoch,
}

#[derive(Clone, Copy)]
pub(crate) struct Keyspace<'d, ID: Identity>(route::Space<'d, ID>);

impl<ID: Identity> PartialEq for Key<'_, ID> {
    fn eq(&self, other: &Self) -> bool {
        self.epoch == other.epoch && self.physical.position() == other.physical.position()
    }
}

impl<ID: Identity> Eq for Key<'_, ID> {}

impl<ID: Identity> hash::Hash for Key<'_, ID> {
    fn hash<H: hash::Hasher>(&self, state: &mut H) {
        self.target().hash(state);
    }
}

impl<'d, ID: Identity> Key<'d, ID> {
    pub(crate) const fn stamp(self) -> pool::Stamp {
        entry::raw::Stamp(self.index(), self.epoch)
    }

    pub const fn physical(self) -> Physical<'d, ID> {
        self.physical
    }

    pub const fn target(self) -> route::Target<'d, ID> {
        self.space.bind(self.lane(), self.epoch)
    }

    pub const fn parts(self) -> table::Parts<ID> {
        self.target().parts()
    }

    pub const fn lane(self) -> indices::SlotIndex {
        indices::SlotIndex::from_index(self.physical.position().into_index())
    }

    pub const fn index(self) -> bounded::raw::U32<0, MAX> {
        self.physical.position().into_index()
    }

    pub const fn epoch(self) -> Epoch {
        self.epoch
    }
}

impl<'d, ID: Identity> Keyspace<'d, ID> {
    pub(super) fn new(space: route::Space<'d, ID>) -> Self {
        Self(space)
    }

    pub(crate) fn parse<C: Class>(
        self,
        target: route::Erased<'d, C, impl route::Selection>,
    ) -> Result<route::Target<'d, ID>, route::Erased<'d, C>> {
        let op = self.0.parse(target)?;
        Ok(route::Target::from(&op))
    }

    pub(super) const fn bind(self, physical: Physical<'d, ID>, epoch: Epoch) -> Key<'d, ID> {
        Key {
            space: self.0,
            physical,
            epoch,
        }
    }
}

const _: () = {
    type Id = KeyTag<0>;
    assert!(mem::size_of::<Key<'static, Id>>() == mem::size_of::<route::Token>());
    assert!(mem::align_of::<Key<'static, Id>>() == mem::align_of::<route::Token>());
    assert!(mem::size_of::<Keyspace<'static, Id>>() == 0);
    assert!(mem::size_of::<Option<Key<'static, Id>>>() == mem::size_of::<Key<'static, Id>>());
    type Target<'d> = route::Target<'d, Id>;
    assert!(mem::size_of::<Target<'_>>() == mem::size_of::<Key<'_, Id>>());
    assert!(mem::align_of::<Target<'_>>() == mem::align_of::<Key<'_, Id>>());
    assert!(mem::size_of::<Option<Target<'_>>>() == mem::size_of::<Target<'_>>());
    assert!(mem::align_of::<Option<Target<'_>>>() == mem::align_of::<Target<'_>>());
    assert!(
        mem::size_of::<(driver::Reference<'_>, Keyspace<'_, Id>)>()
            == mem::size_of::<driver::Reference<'_>>()
    );
};
