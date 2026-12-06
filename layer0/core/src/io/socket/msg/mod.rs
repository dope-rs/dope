use std::mem;

use dope_sys::io::{self, socket, socket::msg::Header};
pub use sealed::{builder::Builder, vectored::Vectored};

pub mod raw;
mod sealed;

/// Maximum number of scatter/gather entries accepted by one socket message.
pub const MAX_IOVECS: usize = <crate::Backend as socket::Socket>::MAX_IOVECS;

/// A complete immutable send pointer graph.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Message<'a> {
    header: &'a Header,
}

// SAFETY: construction bounds the iovec count and byte sum, and Message retains
// the frozen header and its complete input graph through 'a.
unsafe impl<'a> io::raw::Message<'a> for Message<'a> {
    fn header(self) -> &'a Header {
        self.header
    }
}

const _: () = {
    assert!(mem::size_of::<Message<'static>>() == mem::size_of::<&Header>());
    assert!(mem::align_of::<Message<'static>>() == mem::align_of::<&Header>());
    assert!(mem::size_of::<Option<Message<'static>>>() == mem::size_of::<Message<'static>>());
};
