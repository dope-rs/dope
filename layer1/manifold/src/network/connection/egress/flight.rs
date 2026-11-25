use std::{marker, mem::MaybeUninit, pin, ptr::NonNull};

use dope_core::{
    dope_sys::io::socket::msg::{Header, Iovec},
    io::{socket::msg, transfer},
};
use o3::depot::{arena::pool::{self, Unique}, array::copy};

use dope_net::link::egress::Invalid;
use crate::network::connection::egress::metadata::pool::store::index::Index;

/// Pinned descriptor storage for one in-flight vectored send.
pub(crate) struct Entry<const IOV: usize> {
    pub(crate) iovecs: copy::Vec<Iovec, IOV>,
    header: MaybeUninit<Header>,
    pub(crate) bytes: transfer::Len,
    pin: marker::PhantomData<marker::PhantomPinned>,
}

impl<const IOV: usize> Entry<IOV> {
    pub(crate) fn len(self: pin::Pin<&Self>) -> transfer::Len {
        self.bytes
    }

    pub(crate) fn vectored<'a>(self: pin::Pin<&'a mut Self>) -> msg::Vectored<'a, IOV> {
        // SAFETY: the lane cannot acknowledge or clear entries before release.
        let flight = unsafe { self.get_unchecked_mut() };
        // SAFETY: entry and descriptor owners remain retained through release.
        unsafe { msg::raw::Vectored::retain((&mut flight.header, &flight.iovecs, flight.bytes)) }
    }

}

impl<const IOV: usize> Default for Entry<IOV> {
    fn default() -> Self {
        Self {
            iovecs: copy::Vec::new(),
            header: MaybeUninit::uninit(),
            bytes: transfer::Len::ZERO,
            pin: marker::PhantomData,
        }
    }
}

impl<const IOV: usize> Entry<IOV> {
    fn reset(self: pin::Pin<&mut Self>) {
        // SAFETY: the lease reached terminal release; pinned fields do not move.
        let flight = unsafe { self.get_unchecked_mut() };
        flight.iovecs = copy::Vec::new();
        flight.bytes = transfer::Len::ZERO;
    }
}

pub(crate) struct Lease<'d, const IOV: usize> {
    pub(crate) buffer: NonNull<pool::Entry<Entry<IOV>>>,
    pub(crate) head: Index<'d>,
}

impl<'d, const IOV: usize> Lease<'d, IOV> {
    pub(crate) unsafe fn retire(self) {
        let mut buffer = unsafe { Unique::from_raw(self.buffer) };
        buffer.get_mut().reset();
        drop(buffer);
    }

    pub(crate) unsafe fn acknowledge(
        self,
        actual: Option<transfer::Len>,
    ) -> Result<(Index<'d>, transfer::Len), Invalid> {
        let mut buffer = unsafe { Unique::from_raw(self.buffer) };
        let maximum = buffer.get().len();
        let bytes = actual.unwrap_or(maximum);
        let result = if bytes > maximum {
            Err(Invalid::Excess { actual: bytes, maximum })
        } else {
            Ok((self.head, bytes))
        };
        buffer.get_mut().reset();
        drop(buffer);
        result
    }
}

const _: () = {
    let word = std::mem::size_of::<usize>();
    assert!(std::mem::size_of::<Lease<'static, 32>>() == 2 * word);
    assert!(std::mem::size_of::<Option<Lease<'static, 32>>>() == 2 * word);
    assert!(std::mem::size_of::<Entry<32>>() <= 768);
};
