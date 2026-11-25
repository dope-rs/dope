use std::ptr::NonNull;

use dope_sys::io::{reactor::read, socket::addr};

use crate::reactor::input::entry::Header;

#[derive(Clone, Copy)]
pub(in crate::reactor::input) struct Accept<C: read::Context> {
    pub(in crate::reactor::input) header: Header<C>,
    pub(in crate::reactor::input) addr: Option<NonNull<addr::Storage>>,
    pub(in crate::reactor::input) flow: C::Flow,
}
