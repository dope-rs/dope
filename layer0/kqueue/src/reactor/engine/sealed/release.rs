use crate::{reactor::Engine, store::buffer::Lease};
use dope_sys::{io::reactor::ready, memory};

impl<C: ready::Driver> memory::raw::Release<u16> for Engine<C> {
    unsafe fn release(&mut self, bid: u16) {
        unsafe { Lease::recycle(&mut self.state.recv, bid) }
    }
}
