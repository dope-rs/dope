use o3::depot::arena::slab::{
    entries::Exclusive,
    external::{self, Occupied},
};

use crate::driver::{
    route::table::PARTITIONS,
    route::{self, Epoch},
};

#[repr(transparent)]
pub struct Entry<'a, T, Tag: route::Tag>(
    pub(in crate::driver::route::table) Occupied<'a, T, Epoch, Tag, Exclusive<true>, PARTITIONS>,
);

impl<'a, T, Tag: route::Tag> Entry<'a, T, Tag> {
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

    pub fn retire(self) -> external::Withdrawn<'a, T, Epoch, PARTITIONS> {
        self.0.retire()
    }
}
