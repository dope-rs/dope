use dope_sys::io::socket::msg::Header;
use o3::buffer::bytes::bounded;
use std::{io, mem, slice};

use crate::io::{
    socket::msg::{MAX_IOVECS, Message},
    transfer,
};

/// The initialized extents and admitted byte total of one retained native send.
pub struct Vectored<'a, const N: usize = MAX_IOVECS> {
    pub(in crate::io::socket::msg) header: &'a mut mem::MaybeUninit<Header>,
    pub(in crate::io::socket::msg) slices: &'a [io::IoSlice<'a>],
    pub(in crate::io::socket::msg) bytes: transfer::Len,
}

impl<'a, const N: usize> Vectored<'a, N> {
    #[must_use]
    pub fn into_message(self) -> Message<'a> {
        let header = self.header.write(Header::new());
        let slices = self.slices;
        // SAFETY: the retained IoSlices have the Unix iovec ABI and stay fixed through 'a.
        header.bind(unsafe { slice::from_raw_parts(slices.as_ptr().cast(), slices.len()) });
        Message { header }
    }

    #[must_use]
    pub const fn bytes(&self) -> transfer::Len {
        self.bytes
    }

    /// Projects a sole descriptor with its admitted byte bound.
    pub fn contiguous(&self) -> Option<transfer::View<'a>> {
        let [extent] = self.slices else {
            return None;
        };
        // SAFETY: the sole extent has the admitted total of this graph.
        let bytes = unsafe { bounded::raw::Input::new(&extent[..]) };
        Some(transfer::View::from_prefix(bytes.into_prefix()))
    }
}
