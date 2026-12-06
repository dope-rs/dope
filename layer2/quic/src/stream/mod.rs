use crate::conn::stream::resident::slot::store::recv::map;
use crate::errors::detail;
pub use extent::Extent;
use o3::{
    alloc,
    buffer::{
        self, resident,
        storage::{self, inline},
    },
    depot::capacity,
    mem::rc,
};
use o3::{alloc::BoxSliceExt as _, buffer::write::consume::Consume as _};
pub use payload::Payload;
pub(crate) use sealed::batch::Batch;
pub use sealed::buffer::RecvBuffer;
use std::{mem, ops};
use storage::range;

mod extent;
mod payload;
mod sealed;

pub(crate) mod outbound;
pub mod release;
pub(crate) mod retain;
pub mod send;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct Charge {
    pub wire_bytes: usize,
    pub resident_bytes: usize,
    pub segments: usize,
}

impl Charge {
    pub(crate) fn for_buffer(buffer: &send::Buffer<'_>) -> Self {
        if buffer.is_empty() {
            return Self::default();
        }
        Self {
            wire_bytes: buffer.len(),
            resident_bytes: buffer.resident(),
            segments: buffer.segments(),
        }
    }

    /// Allocation-free lower bound for the borrowed-send convenience path.
    pub(crate) fn for_copy(bytes: &[u8]) -> Self {
        if bytes.is_empty() {
            return Self::default();
        }
        Self {
            wire_bytes: bytes.len(),
            resident_bytes: usize::from(bytes.len() > INLINE_SEND_CAPACITY) * bytes.len(),
            segments: 1,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Capacity {
    Allocation {
        error: alloc::Error,
        requested: usize,
    },
    Overflow {
        current: usize,
        additional: usize,
    },
    Limit {
        required: usize,
        available: usize,
    },
    Range(range::Error),
    Retain(rc::Error),
    Count(capacity::Error),
}

impl From<detail::Ranges> for Capacity {
    fn from(error: detail::Ranges) -> Self {
        let detail::Ranges::Ranges {
            current,
            additional: added,
            capacity,
        } = error;
        match current.checked_add(added) {
            Some(required) => Self::Limit {
                required,
                available: capacity,
            },
            None => Self::Overflow {
                current,
                additional: added,
            },
        }
    }
}

/// Successful projection carrying the exact requested receive extent.
#[doc(hidden)]
#[repr(transparent)]
pub struct Projection<B>(B);

impl<B> Projection<B> {
    fn new(bytes: B) -> Self {
        Self(bytes)
    }

    pub(crate) fn into_inner(self) -> B {
        self.0
    }
}

impl<B: AsRef<[u8]>> AsRef<[u8]> for Projection<B> {
    fn as_ref(&self) -> &[u8] {
        self.0.as_ref()
    }
}

/// Physical organization of one receive source.
#[doc(hidden)]
#[derive(Clone, Copy)]
pub enum Layout {
    Full,
    Compact,
}

/// Receive storage exposing accepted ranges while preserving packet ownership.
/// Its `AsRef<[u8]>` length remains stable while the value is owned.
pub trait Recv: AsRef<[u8]> + Sized {
    #[doc(hidden)]
    type Ready: map::raw::Queue<Self>;
    #[doc(hidden)]
    fn layout(&self) -> Layout;
    fn try_copy(bytes: &[u8]) -> Result<Self, Capacity>;
    fn from_vec(bytes: Vec<u8>) -> Self;
    fn try_slice(&self, extent: Extent) -> Result<Projection<Self>, Capacity>;
    fn try_project(self, extent: Extent) -> Result<Projection<Self>, Capacity>;
    fn into_suffix(self, max: usize) -> Self;
}

/// Moves a QUIC segment into the canonical lifetime-branded payload owner
/// without an intermediate `Vec`.
pub trait Retain<'d>: Recv {
    fn try_retain(&mut self) -> Result<storage::Shared<resident::State<'d>>, alloc::Exhausted>;
}

impl Recv for Vec<u8> {
    type Ready = Vec<u8>;

    fn layout(&self) -> Layout {
        Layout::Full
    }

    fn try_copy(bytes: &[u8]) -> Result<Self, Capacity> {
        let owned = Box::<[u8]>::try_copy(bytes).map_err(|error| Capacity::Allocation {
            error: error.into(),
            requested: bytes.len(),
        })?;
        Ok(owned.into_vec())
    }

    fn from_vec(bytes: Vec<u8>) -> Self {
        bytes
    }

    fn try_slice(&self, extent: Extent) -> Result<Projection<Self>, Capacity> {
        Ok(Projection::new(try_copied_range(self, extent.range())?))
    }

    fn try_project(self, extent: Extent) -> Result<Projection<Self>, Capacity> {
        Ok(Projection::new(try_owned_range(self, extent.range())?))
    }

    fn into_suffix(mut self, max: usize) -> Self {
        let count = max.min(self.len());
        if count != 0 {
            self.consume_max(count);
        }
        self
    }
}

impl<'d> Retain<'d> for Vec<u8> {
    fn try_retain(&mut self) -> Result<storage::Shared<resident::State<'d>>, alloc::Exhausted> {
        let owner = storage::Shared::try_from(self)?;
        Ok(storage::Shared::<resident::State<'_>>::from(owner))
    }
}

fn try_copied_range(bytes: &[u8], range: ops::Range<usize>) -> Result<Vec<u8>, Capacity> {
    let bound = bytes.len();
    let Some(bytes) = bytes.get(range.clone()) else {
        return Err(Capacity::Range(range::Error::new(range, bound)));
    };
    <Vec<u8> as Recv>::try_copy(bytes)
}

fn try_owned_range<S: buffer::raw::Store>(
    mut bytes: S,
    range: ops::Range<usize>,
) -> Result<S, Capacity> {
    buffer::raw::Store::project(
        buffer::raw::Input::try_select(&mut bytes, range).map_err(Capacity::Range)?,
    );
    Ok(bytes)
}

pub const INLINE_SEND_CAPACITY: usize = inline::CAPACITY;

const _: () = assert!(mem::size_of::<Extent>() == mem::size_of::<u64>());
const _: () = {
    assert!(mem::size_of::<Projection<Vec<u8>>>() == mem::size_of::<Vec<u8>>());
    assert!(
        mem::size_of::<Projection<RecvBuffer<'static>>>() == mem::size_of::<RecvBuffer<'static>>()
    );
};
const _: () = {
    assert!(mem::align_of::<send::Buffer<'static>>() == mem::align_of::<Vec<u8>>());
};

const _: () = assert!(mem::size_of::<send::Copied>() == mem::size_of::<Vec<u8>>());
