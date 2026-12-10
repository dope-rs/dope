use o3::buffer::{self, bytes};

use crate::io::transfer::{self, sealed};

/// Borrowed byte prefix whose length fits every backend completion ABI.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct View<'a, const NONEMPTY: bool = false>(bytes::Prefix<'a, { transfer::MAX_BYTES }>);

impl<'a> View<'a> {
    pub const fn from_prefix(bytes: bytes::Prefix<'a, { transfer::MAX_BYTES }>) -> Self {
        Self(bytes)
    }

    #[must_use]
    pub fn prefix(bytes: &'a [u8]) -> Self {
        Self(bytes::Prefix::new(bytes))
    }
}

impl<'a> View<'a, true> {
    pub fn from_chunk(chunk: buffer::raw::Chunk<'a, { transfer::MAX_BYTES }>) -> Self {
        Self(sealed::chunk_prefix(chunk))
    }
}

impl<'a, const NONEMPTY: bool> View<'a, NONEMPTY> {
    pub fn nonempty(self) -> Option<View<'a, true>> {
        self.nonzero()?;
        Some(View(self.0))
    }

    #[must_use]
    pub fn into_parts(self) -> (&'a [u8], transfer::Len) {
        let bytes = self.0.as_slice();
        (bytes, self.len())
    }

    pub(crate) const fn into_prefix(self) -> bytes::Prefix<'a, { transfer::MAX_BYTES }> {
        self.0
    }

    #[must_use]
    pub const fn len(&self) -> transfer::Len {
        transfer::Len::from_bound(self.0.len())
    }

    pub const fn nonzero(&self) -> Option<transfer::NonZero> {
        match sealed::positive(self) {
            Some(len) => Some(len),
            None => self.len().nonzero(),
        }
    }

    #[must_use]
    pub const fn as_slice(&self) -> &'a [u8] {
        self.0.as_slice()
    }
}

const _: () = {
    assert!(std::mem::size_of::<View<'static>>() == std::mem::size_of::<&'static [u8]>());
    assert!(std::mem::size_of::<View<'static, true>>() == std::mem::size_of::<View<'static>>());
};
