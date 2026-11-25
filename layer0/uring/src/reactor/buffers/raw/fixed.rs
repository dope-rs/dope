use std::num;

use dope_sys::{memory, memory::Context as _};
use o3::buffer;

use crate::reactor::buffers::{self, Selected};

impl<L: memory::raw::Receive>
    buffer::raw::Fixed<Selected<L::Extent, <L::Extent as memory::raw::Extent>::Length>>
    for buffers::raw::Context<L>
{
    fn resident(&self) -> num::NonZero<u32> {
        self.layout().capacity()
    }

    unsafe fn project<'a, 'id>(
        &'a self,
        buffer: &'a mut Selected<L::Extent, <L::Extent as memory::raw::Extent>::Length>,
        limit: buffer::raw::Limit<'id>,
    ) -> buffer::raw::Projection<'a, 'id> {
        // SAFETY: the caller binds this selected owner and the arena's resident
        // ceiling to this exact context and its original immutable layout.
        unsafe { limit.project(&mut *self.prefix(buffer)) }
    }
}
