use crate::{
    driver::engine::Engine,
    reactor::{buffers::Selected, cq::Buffer},
};
use dope_sys::{engine::ring, memory};
use o3::buffer::storage::provided::native;

impl<C: ring::Context, E: memory::raw::Extent, N: Copy> memory::raw::Release<Selected<E, N>>
    for Engine<C>
{
    unsafe fn release(&mut self, buffer: Selected<E, N>) {
        // SAFETY: this engine retains the original ring and the caller's unique slot.
        unsafe { memory::raw::Release::release(self.ring.owner.storage_mut(), buffer) };
    }
}

impl<C: ring::Context> memory::raw::Release<u16> for Engine<C> {
    unsafe fn release(&mut self, bid: u16) {
        self.ring.owner.storage_mut().defer(Buffer(bid));
    }
}

impl<'d, C: ring::Context, T> memory::raw::Release<native::raw::Pending<'d, T>> for Engine<C> {
    unsafe fn release(&mut self, pending: native::raw::Pending<'d, T>) {
        // SAFETY: the caller consumes the unique pending slot from this engine's mapping.
        unsafe { memory::raw::Release::release(self, pending.into_index()) };
    }
}
