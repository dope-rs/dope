use o3::depot::arena::slab::{entries, external};

use crate::driver::{route, route::table::Key};

pub struct Current<'a, T, Tag: route::Tag>(
    pub(in crate::driver::route) 
        external::Occupied<'a, T, route::Epoch, Tag, entries::Interior<true>>,
);

impl<'a, T, Tag: route::Tag> Current<'a, T, Tag> {
    pub fn key(&self) -> Key<Tag> {
        Key::new(self.0.key())
    }

    pub fn get_mut(&mut self) -> &mut T {
        self.0.get_mut()
    }

    pub fn take(self) -> T {
        self.0.remove()
    }

    pub fn discard(self) {
        self.0.discard();
    }

    pub fn forget(self) {
        self.0.forget();
    }
}
