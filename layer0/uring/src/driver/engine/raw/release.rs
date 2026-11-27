use dope_sys::{engine::ring, memory, memory::buffer};

use crate::{
    Engine,
    reactor::{buffers::Selected, cq::Buffer},
};

impl<C: ring::Context, E: memory::raw::Extent, N: Copy> buffer::raw::Release<Selected<E, N>>
    for Engine<C>
{
    unsafe fn release(&mut self, buffer: Selected<E, N>) {
        // SAFETY: this engine retains the original ring and the caller's unique slot.
        unsafe { buffer::raw::Release::release(self.ring.owner.storage_mut(), buffer) };
    }
}

impl<C: ring::Context> buffer::raw::Release<u16> for Engine<C> {
    unsafe fn release(&mut self, bid: u16) {
        self.ring.owner.storage_mut().defer(Buffer(bid));
    }
}
