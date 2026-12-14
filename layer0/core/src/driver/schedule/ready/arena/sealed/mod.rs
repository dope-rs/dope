use std::{array, cell, marker, mem, num, ops};

pub(in crate::driver::schedule::ready) use layout::Layout;
use layout::TILE_SLOTS;

use o3::{alloc, alloc::tail, depot::queue::links, mem::Lease};

use crate::driver::{
    route,
    schedule::{
        ready,
        ready::{
            DispatchKey, FreeIndex, Local, NodeIndex, NodeKey, ReservedKey, TopologyKey,
            key::{Index, Staged},
            kind::Kind,
            state,
        },
    },
};

mod layout;

#[repr(C, align(64))]
struct Tile {
    cells: [Cell; TILE_SLOTS],
}

#[repr(C)]
struct Cell {
    state: cell::Cell<Kind>,
    link: cell::Cell<Link>,
}

#[derive(Clone, Copy)]
pub(in crate::driver::schedule::ready) struct Link {
    pub(in crate::driver::schedule::ready) next: Option<NodeIndex>,
    pub(in crate::driver::schedule::ready) prev: Option<NodeIndex>,
}

impl Link {
    const EMPTY: Self = Self {
        next: None,
        prev: None,
    };
}

impl Tile {
    fn new(layout: &Layout, tile: usize) -> Self {
        Self {
            cells: array::from_fn(|lane| {
                let offset = (tile * TILE_SLOTS + lane) as u32;
                let index = layout.dynamic + offset;
                let epoch = ready::Generation::INITIAL;
                let kind = if index >= layout.capacity.raw() {
                    Kind::Inactive
                } else {
                    Kind::Free(epoch, layout.next_free(index))
                };
                Cell {
                    state: cell::Cell::new(kind),
                    link: cell::Cell::new(Link::EMPTY),
                }
            }),
        }
    }
}

pub(in crate::driver::schedule::ready) struct Resident<'a, S = state::Any> {
    cell: &'a Cell,
    pub(in crate::driver::schedule::ready) index: num::NonZero<u32>,
    proof: marker::PhantomData<fn(S) -> S>,
}

impl<S> Clone for Resident<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for Resident<'_, S> {}

impl<'a, S> Resident<'a, S> {
    pub(in crate::driver::schedule::ready) fn state(self) -> &'a cell::Cell<Kind> {
        &self.cell.state
    }

    fn set_kind(self, kind: Kind) {
        self.state().set(kind);
    }
}

impl<'a> Resident<'a> {
    pub(super) fn resolve(self, key: ready::Stored) -> Option<Entry<'a>> {
        let epoch = key.epoch();
        match self.state().get() {
            Kind::Dispatch(id, _) if id == epoch => Some(Entry::dispatch(key.dense())),
            Kind::Stream(id, stream) if id == epoch => Some(Entry::dispatch(stream)),
            Kind::Node(_, id, _) if id == epoch => Some(Entry {
                index: key.dense(),
                node: Some(self.cell),
            }),
            _ => None,
        }
    }
}

impl Resident<'_, state::Free> {
    fn free(self) -> (ready::Generation, FreeIndex) {
        let Kind::Free(epoch, next) = self.state().get() else {
            unreachable!("free")
        };
        (epoch, next)
    }
}

impl<'a> Resident<'a, state::Node> {
    pub(in crate::driver::schedule::ready) fn unnode(self, key: NodeKey<'a>) -> ReservedKey<'a> {
        self.set_kind(Kind::Inactive);
        key.reserve()
    }

    pub(in crate::driver::schedule::ready) fn link(self) -> Link {
        self.cell.link.get()
    }

    pub(in crate::driver::schedule::ready) fn set_link(self, link: Link) {
        self.cell.link.set(link);
    }
}

impl<'a> Resident<'a, state::Topology> {
    pub(in crate::driver::schedule::ready) fn root(self) -> (ready::Generation, Link, u64) {
        let Kind::Topology(epoch, link, flags) = self.state().get() else {
            unreachable!("root")
        };
        (epoch, link, flags)
    }

    pub(in crate::driver::schedule::ready) fn flags(self) -> u64 {
        self.root().2
    }

    pub(in crate::driver::schedule::ready) fn set_flags(self, flags: u64) {
        let (epoch, link, _) = self.root();
        self.set_kind(Kind::Topology(epoch, link, flags));
    }

    pub(in crate::driver::schedule::ready) fn links(self, side: state::Lane) -> Link {
        match side {
            state::Lane::First => self.root().1,
            state::Lane::Second => self.cell.link.get(),
        }
    }

    pub(in crate::driver::schedule::ready) fn set_links(self, side: state::Lane, link: Link) {
        match side {
            state::Lane::First => {
                let (epoch, _, flags) = self.root();
                self.set_kind(Kind::Topology(epoch, link, flags));
            }
            state::Lane::Second => self.cell.link.set(link),
        }
    }

    /// Releases this root using its exact owning key.
    pub(in crate::driver::schedule::ready) fn unroot(
        self,
        key: TopologyKey<'a>,
    ) -> ReservedKey<'a> {
        self.set_kind(Kind::Inactive);
        key.reserve()
    }
}

pub(super) struct Entry<'a> {
    pub(super) index: ready::DynamicIndex,
    node: Option<&'a Cell>,
}

impl<'a> Entry<'a> {
    pub(super) fn dispatch(index: ready::DynamicIndex) -> Self {
        Self { index, node: None }
    }

    pub(super) fn node(&self) -> Option<Resident<'a, state::Node>> {
        Some(Resident {
            cell: self.node?,
            index: self.index.0,
            proof: marker::PhantomData,
        })
    }
}

#[repr(transparent)]
pub(in crate::driver::schedule::ready) struct Slots {
    block: tail::raw::Block<Layout, Tile>,
}

pub(in crate::driver::schedule::ready) struct Table {
    pub(in crate::driver::schedule::ready) slots: Slots,
    pub(in crate::driver::schedule::ready) pool: ready::Pool,
}

impl Table {
    pub(in crate::driver::schedule::ready) fn try_new(
        layout: Layout,
    ) -> Result<Self, alloc::Error> {
        let memory = tail::Plan::try_new(layout.tile_count())?.try_allocate()?;
        let mut fill = memory.fill(layout);
        let block = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let tile = Tile::new(vacant.header(), vacant.index());
                    vacant.insert(tile)
                }
                ops::ControlFlow::Break(block) => break block,
            };
        };
        let slots = Slots { block };
        let pool = ready::Pool::new(layout);
        Ok(Self { slots, pool })
    }
}

impl Slots {
    pub(in crate::driver::schedule::ready) fn header(&self) -> Layout {
        *tail::raw::View::new(&self.block).header()
    }

    pub(in crate::driver::schedule::ready) fn resident<S>(
        &self,
        index: impl Into<Index<S>>,
    ) -> Resident<'_, S> {
        let Some(resident) = self.lookup(index.into()) else {
            unreachable!("resident")
        };
        resident
    }

    pub(super) fn lookup<S>(&self, index: Index<S>) -> Option<Resident<'_, S>> {
        let index = index.code();
        let view = tail::raw::View::new(&self.block);
        let dynamic = (index.get() - 1 - view.header().dynamic) as usize;
        let tile = view.as_slice().get(dynamic / TILE_SLOTS)?;
        Some(Resident {
            cell: &tile.cells[dynamic % TILE_SLOTS],
            index,
            proof: marker::PhantomData,
        })
    }

    pub(in crate::driver::schedule::ready) fn target(
        &self,
        index: ready::DynamicIndex,
    ) -> route::Token {
        let Kind::Dispatch(_, target) = self.resident(Local::from(index)).state().get() else {
            unreachable!("dispatch")
        };
        target
    }

    pub(in crate::driver::schedule::ready) fn next(&self, index: FreeIndex) -> FreeIndex {
        self.resident(index).free().1
    }

    pub(in crate::driver::schedule::ready) fn link(
        &self,
        index: FreeIndex,
        next: FreeIndex,
    ) -> FreeIndex {
        let resident = self.resident(index);
        let (epoch, old) = resident.free();
        resident.set_kind(Kind::Free(epoch, next));
        old
    }

    pub(in crate::driver::schedule::ready) fn reserve(
        &self,
        index: FreeIndex,
    ) -> (ReservedKey<'_>, FreeIndex) {
        let resident = self.resident(index);
        let (epoch, next) = resident.free();
        resident.set_kind(Kind::Inactive);
        (ReservedKey::new(index, epoch), next)
    }

    pub(in crate::driver::schedule::ready) fn dispatch<'a>(
        &'a self,
        key: ReservedKey<'a>,
        target: route::Token,
    ) -> DispatchKey<'a> {
        let resident = self.resident(&key);
        resident.set_kind(Kind::Dispatch(key.key().raw().epoch(), target));
        key.dispatch()
    }

    pub(in crate::driver::schedule::ready) fn stream<'a>(
        &'a self,
        key: ReservedKey<'a>,
        stream: ready::DynamicIndex,
    ) -> DispatchKey<'a, true> {
        let resident = self.resident(&key);
        resident.set_kind(Kind::Stream(key.key().raw().epoch(), stream));
        key.dispatch()
    }

    pub(in crate::driver::schedule::ready) fn node<'a>(
        &'a self,
        key: ReservedKey<'a>,
        parent: ready::Key<'a>,
        root: &TopologyKey<'a>,
        local: links::Index,
    ) -> Staged<'a> {
        let resident = self.resident(&key);
        let record = ready::Record::new(parent.raw(), root.into(), local);
        resident.cell.link.set(Link::EMPTY);
        resident.set_kind(Kind::Node(None, key.key().raw().epoch(), record));
        key.stage()
    }

    pub(in crate::driver::schedule::ready) fn topology<'a>(
        &'a self,
        key: ReservedKey<'a>,
    ) -> TopologyKey<'a> {
        let resident = self.resident(&key);
        resident.cell.link.set(Link::EMPTY);
        resident.set_kind(Kind::Topology(key.key().raw().epoch(), Link::EMPTY, 0));
        key.topology()
    }

    pub(in crate::driver::schedule::ready) fn unroute<'a, const STREAM: bool>(
        &'a self,
        key: DispatchKey<'a, STREAM>,
    ) -> ReservedKey<'a> {
        let resident = self.resident(&key);
        resident.set_kind(Kind::Inactive);
        key.reserve()
    }

    pub(in crate::driver::schedule::ready) fn publish<'a>(
        &'a self,
        key: ReservedKey<'a>,
        next: FreeIndex,
    ) {
        let resident = self.resident(&key);
        resident.set_kind(Kind::Free(key.key().raw().epoch(), next));
    }
}

const _: () = {
    assert!(mem::size_of::<Lease<DispatchKey<'static>>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Lease<DispatchKey<'static>>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<FreeIndex>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Cell>() == 4 * mem::size_of::<u64>());
    assert!(mem::size_of::<Link>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Tile>() == 64);
    assert!(mem::align_of::<Tile>() == 64);
    assert!(mem::size_of::<Resident<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Entry<'static>>() == mem::size_of::<Resident<'static>>());
    assert!(mem::size_of::<Option<Entry<'static>>>() == mem::size_of::<Entry<'static>>());
    assert!(
        mem::size_of::<Resident<'static, state::Node>>() == mem::size_of::<Resident<'static>>()
    );
    assert!(mem::size_of::<Slots>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Table>() == 2 * mem::size_of::<usize>());
};
