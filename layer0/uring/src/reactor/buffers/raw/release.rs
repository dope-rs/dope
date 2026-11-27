use dope_sys::{memory, memory::buffer};

use crate::reactor::buffers::{Producer, Selected};

impl<L: memory::raw::Receive, E: memory::raw::Extent, N: Copy> buffer::raw::Release<Selected<E, N>>
    for Producer<L>
{
    unsafe fn release(&mut self, buffer: Selected<E, N>) {
        self.defer(buffer.index);
    }
}
