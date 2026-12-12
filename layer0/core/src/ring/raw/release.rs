use crate::ring::Engine;
use dope_sys::{engine::ring, memory, ring::cqe::flags::Buffer};
use dope_uring::reactor::buffers;

impl<C: ring::Context> memory::raw::Release<u16> for Engine<C> {
    unsafe fn release(&mut self, bid: u16) {
        // SAFETY: the caller returns this engine's unique slot after its final access.
        unsafe { buffers::raw::Producer::release(&mut self.ring, Buffer(bid)) }
    }
}
