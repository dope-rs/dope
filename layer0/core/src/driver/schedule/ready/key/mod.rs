use std::{marker::PhantomData, mem, num};

use o3::{base::num::Step, mem::Return};

use crate::{
    driver,
    driver::{
        route::indices,
        schedule::ready::{self, DispatchKey, Local, NodeKey, ReservedKey, TopologyKey, state},
    },
    io::fd::{handles, identity},
};

pub(in crate::driver::schedule::ready) mod retained;
mod stored;

use retained::Retained;
pub(crate) use stored::Stored;

#[repr(transparent)]
pub(super) struct Phase<'d, S>(ready::Key<'d>, PhantomData<S>);

#[repr(transparent)]
pub(super) struct Staged<'d>(ready::Key<'d>);

pub(in crate::driver::schedule::ready) struct Detached<'d> {
    pub(in crate::driver::schedule::ready) node: ReservedKey<'d>,
    pub(in crate::driver::schedule::ready) root: Option<ReservedKey<'d>>,
}

#[repr(transparent)]
pub(super) struct Index<S>(num::NonZero<u32>, PhantomData<S>);

impl<S> Clone for Index<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for Index<S> {}

impl<S> Index<S> {
    pub(super) const fn code(self) -> num::NonZero<u32> {
        self.0
    }
}

/// Absolute index in the validated shared ready arena.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct DynamicIndex(pub(in crate::driver::schedule::ready) num::NonZero<u32>);

pub(crate) trait QueueIndex {
    fn queue_index(&self) -> DynamicIndex;
}

impl From<DynamicIndex> for Local {
    fn from(index: DynamicIndex) -> Self {
        Self(index.0, PhantomData)
    }
}

impl<S> From<&Phase<'_, S>> for Index<S> {
    fn from(key: &Phase<'_, S>) -> Self {
        Self(key.0.raw().index_code(), PhantomData)
    }
}

impl DynamicIndex {
    pub(in crate::driver) const fn get(self) -> usize {
        (self.0.get() - 1) as usize
    }

    pub(in crate::driver) fn raw(self) -> u32 {
        self.0.get() - 1
    }

    pub(in crate::driver) const fn from_code(code: num::NonZero<u32>) -> Self {
        Self(code)
    }
}

fn descriptor(index: indices::SlotIndex) -> DynamicIndex {
    DynamicIndex(index.stored())
}

impl QueueIndex for identity::Identity<'_> {
    fn queue_index(&self) -> DynamicIndex {
        descriptor((*self).index())
    }
}

impl QueueIndex for identity::Identity<'_, handles::OutboundSlot> {
    fn queue_index(&self) -> DynamicIndex {
        descriptor(handles::PhysicalSlot::from((*self).slot()).into())
    }
}

impl QueueIndex for handles::Accepted {
    fn queue_index(&self) -> DynamicIndex {
        descriptor(self.physical().into())
    }
}

impl QueueIndex for handles::OutboundSlot {
    fn queue_index(&self) -> DynamicIndex {
        descriptor(handles::PhysicalSlot::from(*self).into())
    }
}

impl<'d, S> Phase<'d, S> {
    pub(super) fn key(&self) -> ready::Key<'d> {
        self.0
    }

    pub(super) fn reserve(self) -> ReservedKey<'d> {
        Phase(self.0, PhantomData)
    }
}

impl<'d> Phase<'d, state::Reserved> {
    pub(super) fn new(index: ready::FreeIndex, epoch: ready::Generation) -> Self {
        Self(ready::Key::from_index(index.0, epoch), PhantomData)
    }

    pub(super) fn renew(self) -> Option<Self> {
        let epoch = self.0.raw().epoch().next()?;
        Some(Self::new(ready::FreeIndex::from(self.0), epoch))
    }

    pub(super) fn dispatch<const STREAM: bool>(self) -> DispatchKey<'d, STREAM> {
        Phase(self.0, PhantomData)
    }

    pub(super) fn stage(self) -> Staged<'d> {
        Staged(self.0)
    }

    pub(super) fn topology(self) -> TopologyKey<'d> {
        Phase(self.0, PhantomData)
    }
}

impl<'d, const STREAM: bool> Return for Phase<'d, state::Dispatch<STREAM>> {
    type Item = driver::Reference<'d>;

    fn return_item(self, driver: Self::Item) {
        driver.ready().arena().free_route(self);
    }
}

impl<'d> Return for Phase<'d, state::Topology> {
    type Item = driver::Reference<'d>;

    fn return_item(self, driver: Self::Item) {
        let arena = driver.ready().arena();
        arena.entries.pool.release_root(&arena.entries.slots, self);
    }
}

impl<'d> Staged<'d> {
    pub(super) fn attach(self) -> NodeKey<'d> {
        Phase(self.0, PhantomData)
    }
}

impl<'d> Phase<'d, state::Node> {
    pub(in crate::driver::schedule::ready) fn detach(
        self,
        slots: &'d ready::Slots,
    ) -> Detached<'d> {
        let node = slots.resident(&self);
        let root = ready::Root::detach(slots, node);
        let node = node.unnode(self);
        Detached { node, root }
    }
}

impl Phase<'_, state::Topology> {
    pub(super) fn new(index: ready::FreeIndex, epoch: ready::Generation) -> Self {
        Self(ready::Key::from_index(index.0, epoch), PhantomData)
    }
}

impl Index<state::Free> {
    pub(super) const fn from_code(code: num::NonZero<u32>) -> Self {
        Self(code, PhantomData)
    }
}

impl From<ready::Key<'_>> for Index<state::Free> {
    fn from(key: ready::Key<'_>) -> Self {
        Self(key.raw().index_code(), PhantomData)
    }
}

impl Index<state::Node> {
    pub(super) const fn from_code(code: num::NonZero<u32>) -> Self {
        Self(code, PhantomData)
    }
}

const _: () = {
    assert!(mem::size_of::<Stored>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Retained<'static>>() == mem::size_of::<Stored>());
    assert!(mem::align_of::<Retained<'static>>() == mem::align_of::<Stored>());
    assert!(mem::size_of::<ReservedKey<'static>>() == mem::size_of::<Stored>());
    assert!(mem::size_of::<DispatchKey<'static>>() == mem::size_of::<Stored>());
    assert!(mem::size_of::<Staged<'static>>() == mem::size_of::<Stored>());
    assert!(mem::size_of::<NodeKey<'static>>() == mem::size_of::<Stored>());
    assert!(mem::size_of::<TopologyKey<'static>>() == mem::size_of::<Stored>());
    assert!(mem::size_of::<Option<DispatchKey<'static>>>() == mem::size_of::<Stored>());
    assert!(mem::size_of::<Option<TopologyKey<'static>>>() == mem::size_of::<Stored>());
    assert!(mem::size_of::<ready::FreeIndex>() == mem::size_of::<u32>());
    assert!(mem::size_of::<ready::NodeIndex>() == mem::size_of::<u32>());
    assert!(mem::size_of::<ready::RootIndex>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Local>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Option<ready::NodeIndex>>() == mem::size_of::<u32>());
};
