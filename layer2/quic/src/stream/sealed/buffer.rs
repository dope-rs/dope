use crate::conn::stream::resident::slot::store::recv::map;
use crate::stream::{
    Capacity, Extent, Layout, Projection, Recv, Retain, try_copied_range, try_owned_range,
};
use dope::net::link::egress::data;
use o3::{
    alloc,
    buffer::{self, resident, storage, write::consume::Consume as _},
    depot::arena::linked::fifo,
};
use std::{mem, ops};

/// Receive storage retaining its original driver lifetime.
///
/// A scoped selection cannot be applied through a different receive borrow.
pub struct RecvBuffer<'d, const ADAPTIVE: bool = true> {
    storage: RecvStorage<'d>,
}

enum RecvStorage<'d> {
    Owned(Vec<u8>),
    Compact(storage::Shared),
    Retained(storage::Shared<resident::State<'d>>),
}

impl<'d, const ADAPTIVE: bool> RecvBuffer<'d, ADAPTIVE> {
    pub(crate) fn compact(bytes: storage::Shared) -> Self {
        Self {
            storage: RecvStorage::Compact(bytes),
        }
    }

    pub(crate) fn retained(bytes: storage::Shared<resident::State<'d>>) -> Self {
        Self {
            storage: RecvStorage::Retained(bytes),
        }
    }

    pub fn len(&self) -> usize {
        self.as_ref().len()
    }

    pub fn is_empty(&self) -> bool {
        self.as_ref().is_empty()
    }

    pub fn release(self) {
        drop(self);
    }

    /// Removes an already delivered prefix without replacing the retained
    /// owner. This is the in-place half of Store-to-Ready node transfer.
    pub(crate) fn advance(&mut self, max: usize) -> usize {
        if max == 0 {
            return 0;
        }
        match &mut self.storage {
            RecvStorage::Owned(bytes) => bytes.consume_max(max),
            RecvStorage::Compact(bytes) => bytes.consume_max(max),
            RecvStorage::Retained(bytes) => bytes.consume_max(max),
        }
    }
}

impl<const ADAPTIVE: bool> AsRef<[u8]> for RecvBuffer<'_, ADAPTIVE> {
    fn as_ref(&self) -> &[u8] {
        match &self.storage {
            RecvStorage::Owned(bytes) => bytes,
            RecvStorage::Compact(bytes) => bytes.as_ref(),
            RecvStorage::Retained(bytes) => bytes.as_ref(),
        }
    }
}

impl<const ADAPTIVE: bool> buffer::Residency for RecvBuffer<'_, ADAPTIVE> {
    /// Bytes held by the complete backing allocation. Compact fallback owners
    /// report their exact packet-level accepted-byte capacity; driver owners
    /// report the receive-slot capacity they retain.
    fn resident(&self) -> usize {
        match &self.storage {
            RecvStorage::Owned(bytes) => bytes.capacity(),
            RecvStorage::Compact(bytes) => bytes.resident(),
            RecvStorage::Retained(bytes) => bytes.resident(),
        }
    }
}

impl<const ADAPTIVE: bool> Recv for RecvBuffer<'_, ADAPTIVE> {
    type Ready = fifo::Fifo<map::Tag>;

    fn layout(&self) -> Layout {
        match self.storage {
            RecvStorage::Compact(_) => Layout::Compact,
            RecvStorage::Owned(_) | RecvStorage::Retained(_) => Layout::Full,
        }
    }

    fn try_copy(bytes: &[u8]) -> Result<Self, Capacity> {
        Ok(Self {
            storage: RecvStorage::Owned(Vec::<u8>::try_copy(bytes)?),
        })
    }

    fn from_vec(bytes: Vec<u8>) -> Self {
        Self {
            storage: RecvStorage::Owned(bytes),
        }
    }

    fn try_slice(&self, extent: Extent) -> Result<Projection<Self>, Capacity> {
        let range = extent.range();
        Ok(Projection::new(match &self.storage {
            RecvStorage::Owned(bytes) => Self::from_vec(try_copied_range(bytes, range)?),
            RecvStorage::Compact(bytes) => {
                let bytes = bytes.try_clone().map_err(Capacity::Retain)?;
                Self::compact(try_owned_range(bytes, range)?)
            }
            RecvStorage::Retained(bytes) => {
                let bytes = bytes.try_clone().map_err(Capacity::Retain)?;
                Self::retained(try_owned_range(bytes, range)?)
            }
        }))
    }

    fn try_project(self, extent: Extent) -> Result<Projection<Self>, Capacity> {
        let range = extent.range();
        Ok(Projection::new(match self.storage {
            RecvStorage::Owned(bytes) => Self::from_vec(try_owned_range(bytes, range)?),
            RecvStorage::Compact(bytes) => Self::compact(try_owned_range(bytes, range)?),
            RecvStorage::Retained(bytes) => Self::retained(try_owned_range(bytes, range)?),
        }))
    }

    fn into_suffix(mut self, max: usize) -> Self {
        self.advance(max);
        self
    }
}

// SAFETY: only exclusive access can change the visible range or its contents.
unsafe impl<const ADAPTIVE: bool> buffer::raw::Source for &mut RecvBuffer<'_, ADAPTIVE> {}

// SAFETY: the active variant owns the exact range exposed by RecvBuffer::as_ref.
unsafe impl<const ADAPTIVE: bool> buffer::raw::Store for &mut RecvBuffer<'_, ADAPTIVE> {
    fn restrict(slice: buffer::raw::Input<&mut Self, ops::Range<usize>>) {
        use buffer::raw::{Input, Store};

        let (buffer, range) = slice.into_parts();
        // SAFETY: the exclusive selection still names that variant's unchanged backing.
        unsafe {
            match &mut buffer.storage {
                RecvStorage::Owned(bytes) => Store::project(Input::from_parts(bytes, range)),
                RecvStorage::Compact(bytes) => Store::project(Input::from_parts(bytes, range)),
                RecvStorage::Retained(bytes) => Store::project(Input::from_parts(bytes, range)),
            }
        }
    }
}

// SAFETY: moving the owner preserves its backing and retained packets keep the driver borrow.
unsafe impl<'d, const ADAPTIVE: bool> data::raw::StableOwner<'d> for RecvBuffer<'d, ADAPTIVE> {}

impl<'d, const ADAPTIVE: bool> Retain<'d> for RecvBuffer<'d, ADAPTIVE> {
    fn try_retain(&mut self) -> Result<storage::Shared<resident::State<'d>>, alloc::Exhausted> {
        match &mut self.storage {
            RecvStorage::Owned(bytes) => bytes.try_retain(),
            RecvStorage::Compact(bytes) => Ok(storage::Shared::<resident::State<'_>>::from(
                mem::take(bytes),
            )),
            RecvStorage::Retained(bytes) => Ok(mem::take(bytes)),
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<storage::Shared<resident::State<'static>>>() == 4 * mem::size_of::<usize>()
    );
    assert!(
        mem::align_of::<storage::Shared<resident::State<'static>>>() == mem::align_of::<usize>()
    );
    assert!(mem::size_of::<RecvBuffer<'static>>() == 4 * mem::size_of::<usize>());
};
const _: () = {
    assert!(
        mem::size_of::<RecvBuffer<'static, true>>() == mem::size_of::<RecvBuffer<'static, false>>()
    );
};
