//! Retransmittable stream storage tied to its retained owner lifetime.

use std::convert::Infallible;

use crate::stream::outbound;
use o3::buffer::{
    self, hold,
    segments,
    storage::{self, inline},
    write::consume,
};

pub mod admit;
mod copied;
pub mod raw;
pub use copied::Copied;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub enum Boundary {
    #[default]
    More,
    End,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Overflow {
    Wire { left: usize, right: usize },
    Resident { left: usize, right: usize },
}

impl From<Infallible> for Overflow {
    fn from(error: Infallible) -> Self {
        match error {}
    }
}

const _: () = {
    assert!(size_of::<Boundary>() == size_of::<bool>());
    assert!(align_of::<Boundary>() == align_of::<bool>());
};

/// Retransmittable stream storage with exact retained-owner lifetime.
pub enum Buffer<'d> {
    Inline(inline::Bytes),
    /// Connection-owned allocation eligible for internal cache recycling.
    #[doc(hidden)]
    Copied(Copied),
    Owned(Vec<u8>),
    Allocated(storage::Owned),
    Complete(storage::Exact),
    Retained(segments::raw::Data<'d, (), Infallible>),
}

impl<'d> Buffer<'d> {
    pub fn inline(bytes: &[u8]) -> Result<Self, consume::Error> {
        inline::Bytes::from_slice(bytes).map(Self::Inline)
    }

    pub fn len(&self) -> usize {
        match self {
            Self::Inline(bytes) => bytes.len(),
            Self::Copied(bytes) => bytes.as_slice().len(),
            Self::Owned(bytes) => bytes.len(),
            Self::Allocated(bytes) => bytes.len(),
            Self::Complete(bytes) => buffer::Residency::resident(bytes),
            Self::Retained(bytes) => bytes.len().get(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn segments(&self) -> usize {
        match self {
            Self::Retained(source) => source.count().get() as usize,
            _ => usize::from(!self.is_empty()),
        }
    }

    pub fn resident(&self) -> usize {
        match self {
            Self::Inline(_) => 0,
            Self::Copied(bytes) => bytes.resident(),
            Self::Owned(bytes) => bytes.capacity(),
            Self::Allocated(bytes) => bytes.capacity(),
            Self::Complete(bytes) => buffer::Residency::resident(bytes),
            Self::Retained(bytes) => buffer::Residency::resident(bytes),
        }
    }

    pub(crate) fn recycle_into(self, buffers: &mut outbound::BufferCache) {
        if let Self::Copied(owner) = self {
            buffers.recycle(owner);
        }
    }
}

impl<'d> From<segments::raw::Data<'d, (), Infallible>> for Buffer<'d> {
    fn from(body: segments::raw::Data<'d, (), Infallible>) -> Self {
        Self::Retained(body)
    }
}

impl<'d> From<storage::Owned> for Buffer<'d> {
    fn from(body: storage::Owned) -> Self {
        Self::Allocated(body)
    }
}

impl<'d> From<storage::Exact> for Buffer<'d> {
    fn from(body: storage::Exact) -> Self {
        Self::Complete(body)
    }
}

impl From<&Buffer<'_>> for hold::Charge {
    fn from(body: &Buffer<'_>) -> Self {
        match body {
            Buffer::Inline(_) => Self::default(),
            Buffer::Copied(body) => Self::from_owner(body.as_slice().len(), body.resident()),
            Buffer::Owned(body) => Self::from_owner(body.len(), body.capacity()),
            Buffer::Allocated(body) => Self::from_owner(body.len(), body.capacity()),
            Buffer::Complete(body) => {
                let resident = buffer::Residency::resident(body);
                Self::from_owner(resident, resident)
            }
            Buffer::Retained(body) => body.charge(),
        }
    }
}
