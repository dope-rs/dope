use o3::buffer::segments::scatter;
use o3::buffer::storage;
use std::{mem, pin};

use crate::network::listener;
use dope_core::io::{socket::msg, transfer};
use dope_net::link::egress::data::position;
use o3::{base::num::bounded, buffer::resident};

pub(in crate::network::listener) mod geometry;
pub(in crate::network::listener) mod raw;

pub(in crate::network::listener) const WRITE_BUF_CAP: usize = 16 * 1024;

/// Byte length proven to fit one listener header owner.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::network::listener) struct Len(transfer::Len);

/// A positive length bounded by its fixed header owner.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(in crate::network::listener) struct NonZero(transfer::NonZero);

impl NonZero {
    pub(in crate::network::listener) const fn transfer(self) -> transfer::NonZero {
        self.0
    }
}

impl Len {
    pub(in crate::network::listener) const fn transfer(self) -> transfer::Len {
        self.0
    }

    pub(in crate::network::listener) const fn nonempty(self) -> Option<NonZero> {
        match self.0.nonzero() {
            Some(len) => Some(NonZero(len)),
            None => None,
        }
    }
}

impl From<bounded::raw::U32<0, { WRITE_BUF_CAP as u32 }>> for Len {
    fn from(written: bounded::raw::U32<0, { WRITE_BUF_CAP as u32 }>) -> Self {
        Self(transfer::Len::from(written.widen()))
    }
}

/// One address-stable listener response header buffer.
#[pin_project::pin_project(!Unpin)]
pub(in crate::network::listener) struct Header {
    pub(in crate::network::listener) bytes: [mem::MaybeUninit<u8>; WRITE_BUF_CAP],
}

impl Default for Header {
    fn default() -> Self {
        Self {
            bytes: [mem::MaybeUninit::uninit(); WRITE_BUF_CAP],
        }
    }
}

impl Header {
    pub(in crate::network::listener) fn as_slice(self: pin::Pin<&Self>) -> &[mem::MaybeUninit<u8>] {
        &self.get_ref().bytes
    }
}

/// Pinned retention for one active direct send.
#[pin_project::pin_project(!Unpin)]
pub(crate) struct Flight<B, K, P: position::State> {
    #[pin]
    pub(in crate::network::listener) header: Header,
    pub(in crate::network::listener) source: mem::MaybeUninit<(B, mem::MaybeUninit<K>)>,
    pub(in crate::network::listener) position: mem::MaybeUninit<P>,
    pub(in crate::network::listener) message: msg::raw::Storage<{ listener::IOV_CAP }>,
}

impl<B, K, P: position::State> Default for Flight<B, K, P> {
    fn default() -> Self {
        Self {
            header: Header::default(),
            source: mem::MaybeUninit::uninit(),
            position: mem::MaybeUninit::uninit(),
            message: msg::raw::Storage::default(),
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<
            Flight<storage::Shared<resident::State<'_>>, (), (scatter::raw::Position, ())>,
        >() == mem::size_of::<Flight<storage::Shared<resident::State<'_>>, (), ()>>()
            + mem::size_of::<(scatter::raw::Position, ())>()
    );
    assert!(mem::size_of::<Len>() == mem::size_of::<transfer::Len>());
    assert!(mem::size_of::<NonZero>() == mem::size_of::<Len>());
    assert!(mem::size_of::<Option<NonZero>>() == mem::size_of::<Len>());
    assert!(mem::size_of::<Header>() == WRITE_BUF_CAP);
    assert!(mem::align_of::<Header>() == mem::align_of::<u8>());
    assert!(mem::size_of::<listener::raw::Lease<Header>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Option<listener::raw::Lease<Header>>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<listener::raw::Owned>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<listener::raw::Owned>>() == 2 * mem::size_of::<usize>());
};
