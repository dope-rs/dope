use std::mem;

use o3::buffer::bytes::bounded;

pub use builder::Builder;
use dope_sys::io::{
    self, socket,
    socket::msg::{Header, Iovec},
};

use crate::io::transfer;

mod builder;
pub mod raw;

/// Maximum number of scatter/gather entries accepted by one socket message.
pub const MAX_IOVECS: usize = <crate::Backend as socket::Socket>::MAX_IOVECS;

/// A send message retaining at most `N` iovecs and their exact live byte sum.
pub struct Vectored<'a, const N: usize = MAX_IOVECS> {
    header: &'a mut mem::MaybeUninit<Header>,
    iovs: &'a [Iovec],
    bytes: transfer::Len,
}

impl<'a, const N: usize> Vectored<'a, N> {
    #[must_use]
    pub fn into_message(self) -> Message<'a> {
        let header = self.header.write(Header::new());
        header.bind(self.iovs);
        Message { header }
    }

    #[must_use]
    pub const fn bytes(&self) -> transfer::Len {
        self.bytes
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bytes == transfer::Len::ZERO
    }
}

impl<'a, const N: usize> Vectored<'a, N> {
    fn from_parts(
        header: &'a mut mem::MaybeUninit<Header>,
        iovs: &'a [Iovec],
        bytes: transfer::Len,
    ) -> Self {
        Self {
            header,
            iovs,
            bytes,
        }
    }
}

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

impl<'a, const N: usize> Vectored<'a, N> {
    /// Projects a sole descriptor with its admitted byte bound.
    pub fn contiguous(&self) -> Option<transfer::View<'a>> {
        let [iovec] = self.iovs else {
            return None;
        };
        // SAFETY: the graph retains the sole descriptor's admitted bytes for 'a.
        let bytes = unsafe { bounded::raw::Input::new(socket::raw::Iovec::as_slice(iovec)) };
        Some(transfer::View::from_prefix(bytes.into_prefix()))
    }
}
