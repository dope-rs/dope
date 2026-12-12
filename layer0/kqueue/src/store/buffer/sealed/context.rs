use crate::Unsupported;
use dope_sys::{memory, ring::cqe::flags};
use o3::buffer::{self, storage::provided::native};
use std::num;

pub struct Context<L> {
    layout: L,
    base: *const u8,
}

impl<L> Context<L> {
    pub(in crate::store::buffer) fn new(layout: L, base: *const u8) -> Self {
        Self { layout, base }
    }
}

impl<L: memory::raw::Layout> memory::Context for Context<L> {
    type Layout = L;

    fn layout(&self) -> L {
        self.layout
    }
}

impl<L: memory::raw::Layout> buffer::raw::Fixed<Unsupported> for Context<L> {
    fn resident(&self) -> num::NonZero<u32> {
        self.layout.capacity()
    }

    unsafe fn project<'a, 'id>(
        &'a self,
        buffer: &'a mut Unsupported,
        _: buffer::raw::Limit<'id>,
    ) -> buffer::raw::Projection<'a, 'id> {
        match *buffer {}
    }
}

unsafe impl<L: memory::raw::Layout> native::raw::Context for Context<L> {
    fn resident(&self) -> num::NonZero<u32> {
        self.layout.capacity()
    }

    fn buffer_ptr(&self, bid: u16, resident: num::NonZero<u32>) -> *mut u8 {
        flags::Buffer(bid).address(self.base, resident)
    }
}
