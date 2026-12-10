use crate::{driver::engine::Engine, reactor::cq::flags::Buffer};
use dope_sys::{engine::ring, memory};

impl<C: ring::Context> memory::raw::Release<u16> for Engine<C> {
    unsafe fn release(&mut self, bid: u16) {
        // SAFETY: the caller returns this engine's unique slot after its final access.
        unsafe { self.ring.owner.storage_mut().defer(Buffer(bid)) }
    }
}
