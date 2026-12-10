use crate::stream::{Capacity, Projection, Recv};
use o3::buffer::{self, View, bytes::Source};
use std::ops;

/// One physical receive extent issued with its bounded range part.
#[doc(hidden)]
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Extent {
    from: u32,
    to: u32,
}

impl Extent {
    pub(crate) const fn new(from: u32, to: u32) -> Self {
        Self { from, to }
    }

    const fn range(self) -> ops::Range<usize> {
        self.from as usize..self.to as usize
    }

    pub(super) fn try_bytes(self, bytes: &[u8]) -> Result<&[u8], Capacity> {
        Ok(View::new(bytes)
            .try_get(self.range())
            .map_err(Capacity::Range)?
            .as_slice())
    }

    pub(super) fn try_restrict<S: buffer::raw::Store>(self, mut bytes: S) -> Result<S, Capacity> {
        buffer::raw::Store::project(
            buffer::raw::Input::try_select(&mut bytes, self.range()).map_err(Capacity::Range)?,
        );
        Ok(bytes)
    }

    pub(crate) fn try_slice<'a, B: Recv>(
        self,
        source: &Source<'a, B>,
    ) -> Result<Source<'a, Projection<B>>, Capacity> {
        match source {
            Source::Borrowed(bytes) => self.try_bytes(bytes).map(Source::Borrowed),
            Source::Owned(bytes) => bytes.try_slice(self).map(Source::Owned),
        }
    }

    pub(crate) fn try_project<'a, B: Recv>(
        self,
        source: Source<'a, B>,
    ) -> Result<Source<'a, Projection<B>>, Capacity> {
        match source {
            Source::Borrowed(bytes) => self.try_bytes(bytes).map(Source::Borrowed),
            Source::Owned(bytes) => bytes.try_project(self).map(Source::Owned),
        }
    }
}

const _: () = {
    assert!(usize::BITS >= u32::BITS);
    assert!(size_of::<Extent>() == size_of::<u64>());
};
