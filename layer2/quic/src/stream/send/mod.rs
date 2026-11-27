//! Retransmittable stream storage tied to its retained owner lifetime.

use crate::stream::outbound;
use o3::buffer::{self, segments::Source, storage::inline, write::consume};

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

impl From<std::convert::Infallible> for Overflow {
    fn from(error: std::convert::Infallible) -> Self {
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
    Retained(Source<'d>),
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
            Self::Retained(bytes) => bytes.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn segments(&self) -> usize {
        match self {
            Self::Retained(source) => source.count().into_raw() as usize,
            _ => usize::from(!self.is_empty()),
        }
    }

    pub fn resident(&self) -> usize {
        match self {
            Self::Inline(_) => 0,
            Self::Copied(bytes) => bytes.resident(),
            Self::Owned(bytes) => bytes.capacity(),
            Self::Retained(bytes) => buffer::Residency::resident(bytes),
        }
    }

    pub(crate) fn recycle_into(self, buffers: &mut outbound::BufferCache) {
        if let Self::Copied(owner) = self {
            buffers.recycle(owner);
        }
    }
}
