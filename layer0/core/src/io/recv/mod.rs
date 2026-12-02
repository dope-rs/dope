use o3::mem;
use std::{num::NonZero, ops};

use o3::{
    buffer,
    buffer::{
        bytes::bounded::Value,
        storage::{self, provided},
        write::consume,
    },
};

use crate::io::{recv, transfer, transfer::Length as _};

pub type Shared<'d> = Value<storage::Shared<provided::raw::Owner<'d, ()>>>;

const _: () = {
    assert!(size_of::<Shared<'static>>() == 3 * size_of::<usize>());
};

/// Received storage with its original driver and completion-length proof.
///
/// A temporary view returns a borrow of the receive owner.
#[repr(transparent)]
pub struct Lease<'d>(Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>);

impl<'d> Lease<'d> {
    pub(crate) fn new(buffer: Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>) -> Self {
        Self(buffer)
    }

    pub fn as_slice(&self) -> &[u8] {
        self.0.as_ref()
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        self.0.as_mut()
    }

    /// Returns the exact remaining transfer-bounded length.
    pub fn len(&self) -> transfer::Len {
        self.0.len()
    }

    pub(in crate::io) fn into_inner(self) -> Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>> {
        self.0
    }

    pub fn into_shared(self) -> recv::Shared<'d> {
        self.into()
    }
}

impl AsRef<[u8]> for Lease<'_> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

impl transfer::Length for Lease<'_> {
    fn len(&self) -> transfer::Len {
        self.0.len()
    }
}

// SAFETY: the exclusive provided owner retains the exact initialized range.
unsafe impl buffer::raw::Consume for Lease<'_> {
    fn consume<const MAX: u32>(prefix: buffer::raw::Input<&mut Self, consume::scope::Prefix<MAX>>) {
        let (owner, end) = prefix.into_parts();
        // SAFETY: projection preserves the same exclusive owner, range and end.
        Value::<provided::raw::Slice<&'_ mut [u8], provided::raw::Owner<'_, ()>>>::consume(unsafe {
            buffer::raw::Input::from_parts(&mut owner.0, end)
        });
    }
}

const _: () = {
    assert!(size_of::<Lease<'static>>() == 3 * size_of::<usize>());
};

impl<'d> provided::Mutable<'d> for Lease<'d> {
    type Account = Value<storage::Shared<Option<mem::raw::Owner<provided::raw::Registration<'d, ()>>>>>;
    type Frozen = recv::Shared<'d>;
    type Prefix<'a>
        = Value<provided::raw::Slice<&'a mut [u8], &'a provided::raw::Owner<'d, ()>>>
    where
        Self: 'a;

    fn try_take(&mut self, amount: NonZero<usize>) -> Result<Self::Prefix<'_>, consume::Error> {
        self.0.try_take(amount)
    }
}

impl<'d> From<Lease<'d>> for Shared<'d> {
    fn from(lease: Lease<'d>) -> Self {
        lease.0.into()
    }
}

impl AsMut<[u8]> for Lease<'_> {
    fn as_mut(&mut self) -> &mut [u8] {
        self.0.as_mut()
    }
}

impl<'d> ops::Deref for Lease<'d> {
    type Target = Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

mod raw;
