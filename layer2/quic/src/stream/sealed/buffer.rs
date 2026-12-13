use crate::errors::detail;
use crate::stream::{Capacity, Extent, Layout, Projection, Recv, Retain};
use o3::{
    alloc,
    base::cell::region,
    buffer::{
        self, bytes::scope, resident, segments::scatter::Backing, storage,
        write::consume::Consume as _,
    },
};
use std::{mem, ops};

/// Receive storage retaining its original driver lifetime.
///
/// A scoped selection cannot be applied through a different receive borrow.
pub struct RecvBuffer<'d, const ADAPTIVE: bool = true> {
    storage: Backing<'d>,
}

impl<const ADAPTIVE: bool> Projection<RecvBuffer<'_, ADAPTIVE>> {
    pub(crate) fn try_compact(
        bytes: &storage::Shared,
        range: ops::Range<usize>,
    ) -> Result<Self, detail::Projection> {
        let view = buffer::View::new(bytes)
            .try_get(range)
            .map_err(detail::Projection::Compact)?;
        let compact = view
            .try_retain()
            .map_err(detail::Projection::CompactRetain)?;
        Ok(Self(RecvBuffer::compact(compact)))
    }
}

impl<'d, const ADAPTIVE: bool> RecvBuffer<'d, ADAPTIVE> {
    fn compact(bytes: storage::Shared) -> Self {
        Self {
            storage: Backing::Compact(bytes),
        }
    }

    pub(crate) fn retained(bytes: storage::Shared<resident::State<'d>>) -> Self {
        Self {
            storage: Backing::Retained(bytes),
        }
    }

    pub fn scope<'id>(&mut self, seed: region::Seed<'id>) -> scope::Owner<'id, &mut Backing<'d>> {
        scope::Owner::new(&mut self.storage, seed)
    }

    pub fn into_backing(self) -> Backing<'d> {
        self.storage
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
            Backing::Owned(bytes) => bytes.consume_max(max),
            Backing::Compact(bytes) => bytes.consume_max(max),
            Backing::Retained(bytes) => bytes.consume_max(max),
        }
    }
}

impl<const ADAPTIVE: bool> AsRef<[u8]> for RecvBuffer<'_, ADAPTIVE> {
    fn as_ref(&self) -> &[u8] {
        self.storage.as_ref()
    }
}

impl<const ADAPTIVE: bool> buffer::Residency for RecvBuffer<'_, ADAPTIVE> {
    /// Bytes held by the complete backing allocation. Compact fallback owners
    /// report their exact packet-level accepted-byte capacity; driver owners
    /// report the receive-slot capacity they retain.
    fn resident(&self) -> usize {
        self.storage.resident()
    }
}

impl<const ADAPTIVE: bool> Recv for RecvBuffer<'_, ADAPTIVE> {
    type Ready = ();

    fn layout(&self) -> Layout {
        match self.storage {
            Backing::Compact(_) => Layout::Compact,
            Backing::Owned(_) | Backing::Retained(_) => Layout::Full,
        }
    }

    fn try_copy(bytes: &[u8]) -> Result<Self, Capacity> {
        Ok(Self {
            storage: Backing::Owned(Vec::<u8>::try_copy(bytes)?),
        })
    }

    fn from_vec(bytes: Vec<u8>) -> Self {
        Self {
            storage: Backing::Owned(bytes),
        }
    }

    fn try_slice(&self, extent: Extent) -> Result<Projection<Self>, Capacity> {
        Ok(Projection(match &self.storage {
            Backing::Owned(bytes) => Self::from_vec(Vec::try_copy(extent.try_bytes(bytes)?)?),
            Backing::Compact(bytes) => {
                let bytes = bytes.try_clone().map_err(Capacity::Retain)?;
                Self::compact(extent.try_restrict(bytes)?)
            }
            Backing::Retained(bytes) => {
                let bytes = bytes.try_clone().map_err(Capacity::Retain)?;
                Self::retained(extent.try_restrict(bytes)?)
            }
        }))
    }

    fn try_project(self, extent: Extent) -> Result<Projection<Self>, Capacity> {
        Ok(Projection(match self.storage {
            Backing::Owned(bytes) => Self::from_vec(extent.try_restrict(bytes)?),
            Backing::Compact(bytes) => Self::compact(extent.try_restrict(bytes)?),
            Backing::Retained(bytes) => Self::retained(extent.try_restrict(bytes)?),
        }))
    }

    fn into_suffix(mut self, max: usize) -> Self {
        self.advance(max);
        self
    }
}

impl<'d, const ADAPTIVE: bool> Retain<'d> for RecvBuffer<'d, ADAPTIVE> {
    fn try_retain(&mut self) -> Result<storage::Shared<resident::State<'d>>, alloc::Exhausted> {
        match &mut self.storage {
            Backing::Owned(bytes) => bytes.try_retain(),
            Backing::Compact(bytes) => Ok(storage::Shared::<resident::State<'_>>::from(mem::take(
                bytes,
            ))),
            Backing::Retained(bytes) => Ok(mem::take(bytes)),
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
