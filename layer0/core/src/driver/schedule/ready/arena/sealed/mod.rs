use std::{array, cell, marker, mem, num, ops};

pub(in crate::driver::schedule::ready) use layout::Layout;
use layout::TILE_SLOTS;

use o3::{alloc, alloc::tail, base::num::Step, mem::Lease};
use state::State;

use crate::driver::{
    route,
    schedule::{
        ready,
        ready::{
            key::{
                DispatchKey, FreeIndex, Index, Local, ReservedKey, Staged, TaskIndex, TaskKey,
                TopologyKey,
            },
            kind::Kind,
            state,
        },
    },
};

mod layout;

pub(in crate::driver::schedule::ready) enum Renewal<'d> {
    Reusable(ReservedKey<'d>),
    Retired,
}

#[repr(C, align(64))]
struct Tile {
    cells: [Cell; TILE_SLOTS],
}

#[repr(C)]
struct Cell {
    value: cell::Cell<Value>,
    state: State,
}

#[derive(Clone, Copy)]
union Value {
    free: FreeIndex,
    target: route::Token,
    stream: ready::DynamicIndex,
    task: (ready::Record, Link),
    root: ([Link; 2], u64),
    _retired: (),
}

#[derive(Clone, Copy)]
pub(in crate::driver::schedule::ready) struct Link {
    pub(in crate::driver::schedule::ready) next: Option<TaskIndex>,
    pub(in crate::driver::schedule::ready) prev: Option<TaskIndex>,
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
                let (value, kind) = if index >= layout.capacity.raw() {
                    (Value { _retired: () }, Kind::Retired)
                } else {
                    (
                        Value {
                            free: layout.next_free(index),
                        },
                        Kind::Free,
                    )
                };
                Cell {
                    value: cell::Cell::new(value),
                    state: State::new(ready::Generation::INITIAL, kind),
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
    pub(in crate::driver::schedule::ready) fn state(self) -> &'a State {
        &self.cell.state
    }

    pub(in crate::driver::schedule::ready) fn generation(self) -> ready::Generation {
        self.state().generation()
    }

    pub(in crate::driver::schedule::ready) fn kind(self) -> Kind {
        self.state().kind()
    }

    pub(in crate::driver::schedule::ready) fn set_kind(self, kind: Kind) {
        self.state().set_kind(kind);
    }
}

impl<'a> Resident<'a> {
    pub(super) fn resolve(self, key: ready::Stored) -> Option<Entry<'a>> {
        if self.generation() != key.epoch() {
            return None;
        }
        match self.kind() {
            Kind::Dispatch => Some(Entry::dispatch(key.dense())),
            Kind::Stream => {
                // SAFETY: the live stream projection selected this union arm.
                Some(Entry::dispatch(unsafe {
                    (*self.cell.value.as_ptr()).stream
                }))
            }
            Kind::Task => Some(Entry {
                index: key.dense(),
                task: Some(self.cell),
            }),
            Kind::Free | Kind::Reserved | Kind::Topology | Kind::Retired => None,
        }
    }
}

impl Resident<'_, state::Task> {
    pub(in crate::driver::schedule::ready) fn record(self) -> ready::Record {
        // SAFETY: a live task key or the kind check in resolve selected this row.
        unsafe { (*self.cell.value.as_ptr()).task.0 }
    }

    pub(in crate::driver::schedule::ready) fn link(self) -> Link {
        // SAFETY: only a task resident reads the link initialized with its record.
        unsafe { (*self.cell.value.as_ptr()).task.1 }
    }

    pub(in crate::driver::schedule::ready) fn set_link(self, link: Link) {
        // SAFETY: this resident owns the live task link inside the shared Cell.
        unsafe { (*self.cell.value.as_ptr()).task.1 = link };
    }
}

impl<'a> Resident<'a, state::Topology> {
    pub(in crate::driver::schedule::ready) fn flags(self) -> u64 {
        // SAFETY: the topology key selects the initialized root arm.
        unsafe { (*self.cell.value.as_ptr()).root.1 }
    }

    pub(in crate::driver::schedule::ready) fn set_flags(self, flags: u64) {
        // SAFETY: this root's flags are initialized inside the shared Cell.
        unsafe { (*self.cell.value.as_ptr()).root.1 = flags };
    }

    pub(in crate::driver::schedule::ready) fn links(self, side: state::Lane) -> Link {
        // SAFETY: the topology key selects both initialized lanes.
        unsafe { (*self.cell.value.as_ptr()).root.0[side.index()] }
    }

    pub(in crate::driver::schedule::ready) fn set_links(self, side: state::Lane, link: Link) {
        // SAFETY: this root owns both lane links inside the shared Cell.
        unsafe { (*self.cell.value.as_ptr()).root.0[side.index()] = link };
    }

    /// Releases this root using its exact owning key.
    pub(in crate::driver::schedule::ready) fn unroot(
        self,
        key: TopologyKey<'a>,
    ) -> ReservedKey<'a> {
        self.set_kind(Kind::Reserved);
        key.reserve()
    }
}

pub(super) struct Entry<'a> {
    pub(super) index: ready::DynamicIndex,
    task: Option<&'a Cell>,
}

impl<'a> Entry<'a> {
    pub(super) fn dispatch(index: ready::DynamicIndex) -> Self {
        Self { index, task: None }
    }

    pub(super) fn task(&self) -> Option<Resident<'a, state::Task>> {
        Some(Resident {
            cell: self.task?,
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

    pub(in crate::driver::schedule::ready) fn resident<I: Index>(
        &self,
        index: I,
    ) -> Resident<'_, I::State> {
        let index = index.code();
        let raw = index.get() - 1;
        let dynamic = (raw - self.header().dynamic) as usize;
        let tile = dynamic / TILE_SLOTS;
        let lane = dynamic % TILE_SLOTS;
        // SAFETY: exact index capabilities name live ready slots. `Local` is
        // created only after the arena bounds and descriptor boundary are proved.
        let tile = unsafe {
            tail::raw::View::new(&self.block)
                .as_slice()
                .get_unchecked(tile)
        };
        let cell = &tile.cells[lane];
        Resident {
            cell,
            index,
            proof: marker::PhantomData,
        }
    }

    pub(in crate::driver::schedule::ready) fn target(
        &self,
        index: ready::DynamicIndex,
    ) -> route::Token {
        // SAFETY: only dispatch keys enter the ready bitmap. Removal clears the bit before recycling.
        let item = self.resident(Local(index.0));
        unsafe { (*item.cell.value.as_ptr()).target }
    }

    pub(in crate::driver::schedule::ready) fn next(&self, index: FreeIndex) -> FreeIndex {
        // SAFETY: the pool retained the free-list identity until this lookup.
        unsafe { (*self.resident(index).cell.value.as_ptr()).free }
    }

    pub(in crate::driver::schedule::ready) fn link(&self, index: FreeIndex, next: FreeIndex) {
        self.resident(index).cell.value.set(Value { free: next });
    }

    pub(in crate::driver::schedule::ready) fn reserve(&self, index: FreeIndex) -> ReservedKey<'_> {
        let resident = self.resident(index);
        let epoch = resident.generation();
        resident.set_kind(Kind::Reserved);
        ReservedKey::new(index, epoch)
    }

    pub(in crate::driver::schedule::ready) fn dispatch<'a>(
        &'a self,
        key: ReservedKey<'a>,
        target: route::Token,
    ) -> DispatchKey<'a> {
        let resident = self.resident(&key);
        resident.cell.value.set(Value { target });
        resident.set_kind(Kind::Dispatch);
        key.dispatch()
    }

    pub(in crate::driver::schedule::ready) fn stream<'a>(
        &'a self,
        key: ReservedKey<'a>,
        stream: ready::DynamicIndex,
    ) -> DispatchKey<'a, true> {
        let resident = self.resident(&key);
        resident.cell.value.set(Value { stream });
        resident.set_kind(Kind::Stream);
        key.dispatch()
    }

    pub(in crate::driver::schedule::ready) fn task<'a>(
        &'a self,
        key: ReservedKey<'a>,
        parent: ready::Key<'a>,
        root: &TopologyKey<'a>,
        local: u32,
    ) -> Staged<'a> {
        let resident = self.resident(&key);
        let record = ready::Record::new(parent.raw(), ready::RootIndex::new(root), local);
        resident.cell.value.set(Value {
            task: (record, Link::EMPTY),
        });
        resident.set_kind(Kind::Task);
        key.stage()
    }

    pub(in crate::driver::schedule::ready) fn topology<'a>(
        &'a self,
        key: ReservedKey<'a>,
    ) -> TopologyKey<'a> {
        let resident = self.resident(&key);
        resident.cell.value.set(Value {
            root: ([Link::EMPTY; 2], 0),
        });
        resident.set_kind(Kind::Topology);
        key.topology()
    }

    pub(in crate::driver::schedule::ready) fn unroute<'a, const STREAM: bool>(
        &'a self,
        key: DispatchKey<'a, STREAM>,
    ) -> ReservedKey<'a> {
        let resident = self.resident(&key);
        resident.set_kind(Kind::Reserved);
        key.reserve()
    }

    pub(in crate::driver::schedule::ready) fn untask<'a>(
        &'a self,
        key: TaskKey<'a>,
    ) -> ReservedKey<'a> {
        let resident = self.resident(&key);
        resident.set_kind(Kind::Reserved);
        key.reserve()
    }

    pub(in crate::driver::schedule::ready) fn renew<'a>(
        &'a self,
        key: ReservedKey<'a>,
    ) -> Renewal<'a> {
        let resident = self.resident(&key);
        let index = FreeIndex::from_code(resident.index);
        match resident.generation().next() {
            Some(next) => {
                resident.state().set_epoch(next);
                Renewal::Reusable(ReservedKey::new(index, next))
            }
            None => {
                resident.set_kind(Kind::Retired);
                Renewal::Retired
            }
        }
    }

    pub(in crate::driver::schedule::ready) fn publish<'a>(
        &'a self,
        key: ReservedKey<'a>,
        next: FreeIndex,
    ) {
        let resident = self.resident(&key);
        resident.cell.value.set(Value { free: next });
        resident.set_kind(Kind::Free);
    }
}

const _: () = {
    assert!(mem::size_of::<Lease<DispatchKey<'static>>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Lease<DispatchKey<'static>>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<FreeIndex>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Value>() == 3 * mem::size_of::<u64>());
    assert!(mem::align_of::<Value>() == mem::align_of::<u64>());
    assert!(mem::size_of::<Link>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Tile>() == 64);
    assert!(mem::align_of::<Tile>() == 64);
    assert!(mem::size_of::<Resident<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Entry<'static>>() == mem::size_of::<Resident<'static>>());
    assert!(mem::size_of::<Option<Entry<'static>>>() == mem::size_of::<Entry<'static>>());
    assert!(
        mem::size_of::<Resident<'static, state::Task>>() == mem::size_of::<Resident<'static>>()
    );
    assert!(mem::size_of::<Slots>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Table>() == 2 * mem::size_of::<usize>());
};
