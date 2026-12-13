use o3::{alloc, buffer::pool};

use dope_sys::io::reactor;

#[derive(Clone, Copy, Debug)]
pub enum Create {
    Layout(dope_sys::Errno),
    Buffer(pool::CreateError),
    Allocation(alloc::Error),
    Queue(alloc::Error),
    Reactor(reactor::Create),
}
