use crate::driver::route::table::entries::vacant;
use crate::driver::route::table::sealed;
use o3::depot::arena::slab::{
    entries::Exclusive,
    external::{self, Occupied},
};
use o3::depot::{self, index::Initialized};

use crate::driver::{
    route::table::{self, PARTITIONS},
    route::{self, Epoch},
};

#[repr(transparent)]
pub struct Entry<'a, T, Tag: route::Tag>(
    pub(in crate::driver::route::table) Occupied<'a, T, Epoch, Tag, Exclusive<true>, PARTITIONS>,
);

impl<'a, T, Tag: route::Tag> From<depot::raw::Proof<vacant::Entry<'a, T, Tag>, Initialized<T>>>
    for Entry<'a, T, Tag>
{
    fn from(proof: depot::raw::Proof<vacant::Entry<'a, T, Tag>, Initialized<T>>) -> Self {
        Self(sealed::publish(proof))
    }
}

impl<'a, T, Tag: route::Tag> Entry<'a, T, Tag> {
    pub fn key(&self) -> table::Key<Tag> {
        table::Key::new(self.0.key())
    }

    pub fn index(&self) -> u32 {
        self.0.key().index()
    }

    pub fn is_full(&self) -> bool {
        self.0.is_full()
    }

    pub fn get(&self) -> &T {
        self.0.get()
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.0.get_mut()
    }

    pub fn into_mut(self) -> &'a mut T {
        self.0.into_mut()
    }

    pub fn remove(self) -> T {
        self.0.remove()
    }

    pub fn retire(self) -> external::raw::Withdrawn<'a, T, Epoch, PARTITIONS, true> {
        self.0.retire()
    }

    /// Destroys the occupied value in place before returning its exact slot.
    pub fn discard(self) {
        self.0.discard();
    }
}
