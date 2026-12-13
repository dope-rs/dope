use o3::alloc;

use dope_sys::io::reactor;

#[derive(Clone, Copy, Debug)]
pub enum Create {
    Layout(dope_sys::Errno),
    Allocation(alloc::Error),
    Queue(alloc::Error),
    Reactor(reactor::Create),
}
