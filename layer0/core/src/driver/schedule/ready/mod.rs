use dope_sys::io::reactor::event;
use std::{cell, marker, mem, num};

use arena::{
    cells::{Entry, Renewal, Resident, Slots, Table},
    layout, payload, pool, topology,
};
pub use key::retained::Retained;
use key::{
    Detached, DispatchKey, FreeIndex, Index, ReservedKey, RootIndex, Staged, TaskIndex, TaskKey,
    TopologyKey,
};
pub(crate) use key::{DynamicIndex, QueueIndex, Stored};
use kind::Kind;
use layout::Layout;
use o3::{
    alloc::{self, Error, array},
    base::num::Generation,
    depot::{self, index::bitmap},
    mem::Lease,
};
use payload::{Link, Task};
use pool::{Chain, Pool};
use record::Record;
use topology::Topology;

use crate::{
    dope_sys::Budget as _,
    driver::{
        self,
        receive::{self, credit},
        route::{self, indices},
        settings,
    },
    executor::{
        self,
        drive::turn::{modes, routes, scope},
    },
    io::fd::{domain, identity},
    topology::lending,
};

mod arena;
mod record;

pub(super) enum Lane {}

/// Proof that a retained ready generation no longer occupies its slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stale;

/// Readiness observed while taking one exact live slot.
#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
pub enum Readiness {
    Idle,
    Ready,
}

/// Dynamic ready capacity was exhausted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(transparent)]
pub struct Capacity {
    available: u32,
}

impl Capacity {
    const fn new(free: u32) -> Self {
        Self { available: free }
    }

    #[must_use]
    pub const fn available(self) -> usize {
        self.available as usize
    }
}

#[derive(Clone, Copy)]
pub(in crate::driver) struct Access<'a, 'd> {
    borrow: marker::PhantomData<fn(&'a ()) -> &'a ()>,
    driver: driver::Invariant<'d>,
}

impl<'d> Access<'_, 'd> {
    pub(in crate::driver) fn new<'a>(driver: &'a driver::Reference<'d>) -> Access<'a, 'd>
    where
        'd: 'a,
    {
        Access {
            borrow: marker::PhantomData,
            driver: driver.brand,
        }
    }

    fn bind(self, stored: Stored) -> Key<'d> {
        Key {
            stored,
            arena: self.driver,
        }
    }
}

enum TaskParent<'d> {
    Root,
    Task(Key<'d>),
    Stale,
}

#[doc(hidden)]
pub mod task;
pub mod wake;

/// A generation-checked address in a driver's local ready queue.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Key<'d> {
    stored: Stored,
    arena: driver::Invariant<'d>,
}

impl PartialEq for Key<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.stored == other.stored
    }
}

impl Eq for Key<'_> {}

impl<'d> Key<'d> {
    fn from_index(index: num::NonZero<u32>, epoch: Generation) -> Self {
        Self {
            stored: Stored::from_parts(index, epoch),
            arena: driver::Invariant(marker::PhantomData),
        }
    }

    pub(in crate::driver) const fn raw(self) -> Stored {
        self.stored
    }
}

#[derive(Clone, Copy)]
struct Address<'d> {
    driver: driver::Reference<'d>,
    key: Retained<'d>,
}

impl PartialEq for Address<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for Address<'_> {}

impl<'d> Address<'d> {
    fn new(driver: driver::Reference<'d>, key: Key<'d>) -> Self {
        Self {
            driver,
            key: Retained(key),
        }
    }

    fn wake(self) {
        self.driver.ready().activate(self.key.0);
    }

    fn belongs_to(self, driver: driver::Reference<'_>) -> bool {
        self.driver.is_same(driver)
    }

    fn key(self) -> Key<'d> {
        self.key.0
    }

    fn retarget(self, key: Key<'d>) -> Self {
        Self::new(self.driver, key)
    }
}

/// A generation-checked driver readiness target that cannot name a task node.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Target<'d> {
    address: Address<'d>,
}

impl PartialEq for Target<'_> {
    fn eq(&self, other: &Self) -> bool {
        self.address == other.address
    }
}

impl Eq for Target<'_> {}

impl<'d> Target<'d> {
    pub(crate) fn new(driver: driver::Reference<'d>, key: Key<'d>) -> Self {
        Self {
            address: Address::new(driver, key),
        }
    }

    pub fn wake(self) {
        self.address.wake();
    }

    #[doc(hidden)]
    pub fn key(&self) -> Retained<'d> {
        self.address.key
    }

    pub(in crate::driver) fn receive(self) -> (driver::Reference<'d>, Stored) {
        (self.address.driver, self.address.key.raw())
    }

    fn address(self) -> Address<'d> {
        self.address
    }
}

#[derive(Clone, Copy)]
pub struct Handle<'d> {
    driver: driver::Reference<'d>,
    id: identity::Identity<'d>,
}

impl<'d> Handle<'d> {
    pub(in crate::driver) const fn new(
        driver: driver::Reference<'d>,
        id: identity::Identity<'d>,
    ) -> Self {
        Self { driver, id }
    }

    pub fn set_target<Tag: route::Tag>(self, target: route::Operation<'d, Tag>) {
        self.driver
            .descriptors()
            .set_target(self.id, target.into_token());
    }

    pub fn activate(self) {
        if self.driver.descriptors().target(self.id).is_some() {
            self.driver.ready().arena().activate_fd(self.id);
        }
    }

    pub fn key(self) -> Key<'d> {
        let index = self.id.queue_index();
        Key::from_index(index.0, self.id.generation())
    }

    pub fn target(self) -> Target<'d> {
        Target::new(self.driver, self.key())
    }
}

/// One ready slot branded by both driver domain and route tag.
///
pub struct Slot<'d, Tag: route::Tag> {
    owner: Lease<DispatchKey<'d>>,
    target: marker::PhantomData<*mut Tag>,
}

impl<'d, Tag: route::Tag> Slot<'d, Tag> {
    fn new(driver: driver::Reference<'d>, key: DispatchKey<'d>) -> Self {
        Self {
            owner: Lease::new(key, driver),
            target: marker::PhantomData,
        }
    }

    pub fn activate(&self) {
        let arena = self.owner.item().ready().arena();
        arena.ready.insert(self.dispatch_key().key().raw().dense());
    }

    /// Takes readiness for this exact live slot without draining other entries.
    #[must_use]
    pub fn take(&self) -> Readiness {
        let arena = self.owner.item().ready().arena();
        arena.ready.remove(self.dispatch_key().key().raw().dense())
    }

    /// Returns the driver- and generation-branded root owned by this slot.
    pub fn target(&self) -> Target<'d> {
        Target::new(*self.owner.item(), self.dispatch_key().key())
    }

    fn dispatch_key(&self) -> &DispatchKey<'d> {
        self.owner.sink()
    }
}

const _: () = {
    assert!(mem::size_of::<Readiness>() == mem::size_of::<u8>());
    assert!(mem::size_of::<usize>() >= mem::size_of::<u32>());
    assert!(mem::size_of::<Access<'static, 'static>>() == 0);
};
const _: () = {
    assert!(mem::size_of::<Key<'static>>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Key<'static>>>() == mem::size_of::<Key<'static>>());
    assert!(mem::size_of::<Option<Retained<'static>>>() == mem::size_of::<Retained<'static>>());
    assert!(mem::size_of::<DispatchKey<'static>>() == mem::size_of::<Key<'static>>());
    assert!(mem::align_of::<DispatchKey<'static>>() == mem::align_of::<Key<'static>>());
    assert!(mem::size_of::<Slot<'static, route::KeyTag<0>>>() == 2 * mem::size_of::<usize>());
};
const _: () = assert!(mem::size_of::<Target<'static>>() == 2 * mem::size_of::<usize>());
const _: () = {
    assert!(mem::size_of::<Handle<'static>>() == 2 * mem::size_of::<usize>());
};

mod key;
mod kind;
mod state;

#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Context<'d>(driver::Reference<'d>);

impl<'d> Context<'d> {
    pub(in crate::driver) const fn new(driver: driver::Reference<'d>) -> Self {
        Self(driver)
    }

    pub(crate) fn arena(self) -> &'d Arena {
        self.0.shared.context().schedule.owner.context()
    }

    pub(crate) fn handle(self, id: identity::Identity<'d>) -> Handle<'d> {
        Handle::new(self.0, id)
    }

    pub fn make_slot<Tag: route::Tag>(
        self,
        target: route::Operation<'d, Tag>,
    ) -> Result<Slot<'d, Tag>, Capacity> {
        let arena = self.arena();
        let key = arena
            .entries
            .pool
            .try_dispatch(&arena.entries.slots, target.into_token())?;
        Ok(Slot::new(self.0, key))
    }

    /// Activates a key branded by this exact driver domain.
    ///
    pub fn activate(self, key: Key<'d>) {
        self.arena()
            .complete(Access::new(&self.0), Retained::new(key));
    }

    /// Activates a retained key when its generation is still current.
    pub fn try_activate(self, key: Retained<'d>) -> Result<(), Stale> {
        self.arena().try_retained(key)
    }

    pub fn has_ready(self) -> bool {
        self.arena().has_ready()
    }
}

const _: () =
    assert!(mem::size_of::<Context<'static>>() == mem::size_of::<driver::Reference<'static>>());

pub(crate) struct Arena {
    descriptors: domain::Domain,
    ready: Set,
    entries: Table,
}

impl Arena {
    pub(in crate::driver) fn new(plan: settings::Plan<'_>) -> Result<Self, alloc::Error> {
        let layout = Layout::new(plan);
        Ok(Self {
            descriptors: domain::Domain::try_from(plan.config().file_slots())?,
            ready: Set::try_new(plan.ready())?,
            entries: Table::try_new(layout)?,
        })
    }

    pub(crate) const fn descriptors(&self) -> &domain::Domain {
        &self.descriptors
    }

    pub(crate) fn unqueue_fd(&self, slot: &impl QueueIndex) {
        self.ready.clear(slot.queue_index());
    }

    pub(crate) fn activate_fd(&self, id: identity::Identity<'_>) {
        self.ready.insert(QueueIndex::queue_index(&id));
    }

    fn resolve(&self, key: Stored) -> Option<Entry<'_>> {
        let index = key.dense();
        let header = self.entries.slots.header();
        if index.get() < header.descriptors.count().get() {
            // SAFETY: this index is inside the admitted native descriptor prefix.
            let slot = unsafe { indices::SlotIndex::encode(index.raw()) };
            self.descriptors.target_for(slot, key.epoch())?;
            return Some(Entry::Dispatch(index));
        }
        if index.get() >= header.capacity.raw() as usize {
            return None;
        }
        let resident = self.entries.slots.resident(key::Local(index.0));
        if resident.generation() != key.epoch() {
            return None;
        }
        match resident.kind() {
            Kind::Dispatch => Some(Entry::Dispatch(index)),
            Kind::Task => {
                let task = Resident::<state::Task> {
                    cell: resident.cell,
                    index: index.0,
                    proof: marker::PhantomData,
                };
                Some(Entry::Task(task.bound(), TaskIndex::from_code(index.0)))
            }
            Kind::Free | Kind::Reserved | Kind::Topology | Kind::Retired => None,
        }
    }

    fn queue_entry<'a, 'd>(&'a self, access: Access<'a, 'd>, entry: Entry<'a>)
    where
        'd: 'a,
    {
        use task::Activation;

        match entry {
            Entry::Task(task, index) => {
                let record = task.record();
                let topology = Topology::at(&self.entries.slots, record.topology());
                if topology.activate(index) == Activation::Queued {
                    self.complete(access, Retained::new(access.bind(record.parent())));
                }
            }
            Entry::Dispatch(index) => self.ready.insert(index),
        }
    }

    fn free_route<'d>(&'d self, key: DispatchKey<'d>) {
        let index = key.key().raw().dense();
        let held = self.entries.slots.unroute(key);
        self.ready.clear(index);
        self.entries.pool.recycle(&self.entries.slots, held);
    }

    fn reclaim_task<'d>(&'d self, key: TaskKey<'d>) -> Renewal<'d> {
        let Detached { task, root } = key.detach(&self.entries.slots);
        if let Some(root) = root {
            self.entries.pool.recycle(&self.entries.slots, root);
        }
        self.entries.slots.renew(task)
    }

    pub(crate) fn has_ready(&self) -> bool {
        !self.ready.is_empty()
    }

    fn task_parent<'a, 'd>(&'a self, access: Access<'a, 'd>, key: Key<'d>) -> TaskParent<'d>
    where
        'd: 'a,
    {
        let Some(entry) = self.resolve(key.raw()) else {
            return TaskParent::Stale;
        };
        match entry {
            Entry::Task(task, _) => TaskParent::Task(access.bind(task.record().parent())),
            Entry::Dispatch(_) => TaskParent::Root,
        }
    }

    pub(in crate::driver) fn is_dispatch(&self, proof: receive::Proof) -> bool {
        self.try_index(proof.key()).is_some()
    }

    pub(in crate::driver) fn credit_ready(&self, proof: credit::Proof<'_>) {
        if let Some(index) = self.try_index(proof.key()) {
            self.ready.insert(index);
        }
    }

    pub(in crate::driver) fn try_receive(
        &self,
        proof: receive::Proof,
    ) -> Result<(), receive::Proof> {
        let key = proof.key();
        let Some(index) = self.try_index(key) else {
            return Err(proof);
        };
        self.ready.insert(index);
        Ok(())
    }

    pub(in crate::driver) fn try_retained(&self, key: Retained<'_>) -> Result<(), Stale> {
        let Some(index) = self.try_index(key.raw()) else {
            return Err(Stale);
        };
        self.ready.insert(index);
        Ok(())
    }

    /// Activates a completion key that may name a dispatch or nested task.
    fn complete<'a, 'd>(&'a self, access: Access<'a, 'd>, key: Retained<'d>)
    where
        'd: 'a,
    {
        let Some(entry) = self.resolve(key.raw()) else {
            return;
        };
        self.queue_entry(access, entry);
    }

    fn try_index(&self, key: Stored) -> Option<DynamicIndex> {
        match self.resolve(key)? {
            Entry::Dispatch(index) => Some(index),
            Entry::Task(_, _) => None,
        }
    }
}

/// Ready indices isolated into stable drain batches.
struct Set {
    store: Store,
}

impl Set {
    fn try_new(capacity: settings::Ready) -> Result<Self, alloc::Error> {
        Ok(Self {
            store: Store::try_new(capacity)?,
        })
    }

    fn is_empty(&self) -> bool {
        use bitmap::Access as _;

        self.store.is_empty(Side::A) && self.store.is_empty(Side::B)
    }

    fn insert(&self, index: DynamicIndex) {
        self.store.insert(self.store.state().active(), index)
    }

    fn remove(&self, index: DynamicIndex) -> Readiness {
        self.store.remove(index, Readiness::Ready, Readiness::Idle)
    }

    fn clear(&self, index: DynamicIndex) {
        self.store.remove(index, (), ())
    }

    fn start(&self) -> Option<Side> {
        use bitmap::Access as _;

        let state = self.store.state();
        match state.phase() {
            Phase::Draining => None,
            Phase::Paused(side) => Some(if self.store.is_empty(side) {
                state.active()
            } else {
                side
            }),
            Phase::Idle => Some(state.active()),
        }
    }

    fn pause(&self, side: Side) {
        use bitmap::Access as _;

        if self.store.is_empty(side) {
            self.seal(side);
        } else {
            self.store.state().paused(side);
        }
    }

    fn seal(&self, side: Side) {
        use bitmap::Access as _;

        let pending = side.other();
        let state = self.store.state();
        if self.store.is_empty(pending) {
            state.idle(pending);
        } else {
            state.paused(pending);
        }
    }
}

const _: () = assert!(mem::size_of::<Set>() == 4 * mem::size_of::<usize>());

const WORD_BITS: usize = usize::BITS as usize;
const ENTRIES_PER_WORD: usize = WORD_BITS / 2;
const LOW_MASK: usize = usize::MAX / 3;
const SIDE_MASKS: [usize; 2] = [LOW_MASK, LOW_MASK << 1];

struct Store {
    cells: array::raw::Block<cell::Cell<usize>, Extent, (State, [cell::Cell<u32>; 2])>,
}

#[derive(Clone, Copy)]
struct Extent {
    capacity: settings::Ready,
    shape: bitmap::Shape<num::NonZero<u32>>,
}

impl Extent {
    const fn capacity(self) -> usize {
        self.capacity.raw() as usize
    }

    fn base(self) -> usize {
        self.shape.bits()
    }

    fn summary(self) -> usize {
        self.shape.words()
    }
}

// SAFETY: the immutable ready capacity determines one exact length in every copy.
unsafe impl alloc::raw::Extent for Extent {
    fn len(&self) -> usize {
        self.base() + 2 * self.summary()
    }
}

// SAFETY: the immutable ready extent bounds both initialized summary planes.
// Only bitmap operations mutate them; base transitions maintain their exact occupancy.
// The nonempty ready capacity admits every packed word and summary level.
unsafe impl depot::raw::Words for Store {
    type Plane = Side;
    type Size = num::NonZero<u32>;

    fn shape(&self) -> bitmap::Shape<num::NonZero<u32>> {
        self.cells.extent().shape
    }

    fn words(&self, side: Side) -> &[bitmap::Word] {
        let extent = self.cells.extent();
        let end = extent.base() + (side.index() + 1) * extent.summary();
        let cells: &[cell::Cell<usize>] = &self.cells;
        // SAFETY: Extent allocates the complete exact summary after the packed base.
        bitmap::Word::from_cells(unsafe { cells.get_unchecked(end - extent.summary()..end) })
    }
}

impl Store {
    fn try_new(capacity: settings::Ready) -> Result<Self, Error> {
        let words =
            num::NonZero::<u32>::MIN.saturating_add((capacity.raw() - 1) / ENTRIES_PER_WORD as u32);
        let extent = Extent {
            capacity,
            shape: bitmap::Shape::<num::NonZero<u32>>::new(words),
        };
        let state = (State::new(), [const { cell::Cell::new(0) }; 2]);
        let cells = array::raw::Block::try_new(extent, state)?.repeat_with(cell::Cell::default);
        Ok(Self { cells })
    }

    fn state(&self) -> &State {
        &self.cells.state().0
    }

    fn at(&self, index: DynamicIndex) -> bitmap::raw::Row<&Store> {
        let row = (index.get() / ENTRIES_PER_WORD) as u32 + 1;
        // SAFETY: private callers supply this arena's admitted index.
        // Packing keeps the one-based row inside the nonzero u32 domain.
        bitmap::raw::Row::from_source(unsafe {
            depot::raw::Proof::new((self, num::NonZero::<u32>::new_unchecked(row)))
        })
    }

    /// Publishes one insertion or removal on the caller's exact side.
    /// Only that side can change occupancy; the other plane remains unchanged.
    fn publish<'s, const SET: bool>(
        &'s self,
        row: bitmap::raw::Row<&'s Store>,
        side: Side,
        before: usize,
        after: usize,
    ) {
        // SAFETY: the row retains this exact packed position inside the extent.
        unsafe { self.base().get_unchecked(row.index()) }.set(after);
        let stable = if SET { before } else { after };
        if stable & SIDE_MASKS[side.index()] == 0 {
            row.update::<SET>(side);
        }
    }

    fn insert(&self, side: Side, index: DynamicIndex) {
        let row = self.at(index);
        let shift = (index.get() % ENTRIES_PER_WORD) * 2;
        // SAFETY: the row retains this exact packed position inside the extent.
        let word = unsafe { self.base().get_unchecked(row.index()) };
        let current = word.get();
        if current & (3usize << shift) != 0 {
            return;
        }
        self.publish::<true>(
            row,
            side,
            current,
            current | (1usize << (shift + side.index())),
        );
    }

    /// Removes the sole side encoded by an insertion into an empty packed position.
    fn remove<R>(&self, index: DynamicIndex, removed: R, absent: R) -> R {
        let row = self.at(index);
        let shift = (index.get() % ENTRIES_PER_WORD) * 2;
        // SAFETY: the row retains this exact packed position inside the extent.
        let word = unsafe { self.base().get_unchecked(row.index()) };
        let current = word.get();
        let bits = current & (3usize << shift);
        if bits == 0 {
            return absent;
        }
        let side = if bits & LOW_MASK != 0 {
            Side::A
        } else {
            Side::B
        };
        self.publish::<false>(row, side, current, current & !bits);
        removed
    }

    fn next(&self, side: Side) -> Option<DynamicIndex> {
        let start = self.cursor(side).get() as usize;
        match self.take(side, start) {
            None if start != 0 => self.take(side, 0),
            item => item,
        }
    }

    fn base(&self) -> &[cell::Cell<usize>] {
        let cells: &[cell::Cell<usize>] = &self.cells;
        unsafe { cells.get_unchecked(..self.cells.extent().base()) }
    }

    fn cursor(&self, side: Side) -> &cell::Cell<u32> {
        &self.cells.state().1[side.index()]
    }

    fn take(&self, side: Side, start: usize) -> Option<DynamicIndex> {
        if start >= self.cells.extent().capacity() {
            return None;
        }
        let shift = (start % ENTRIES_PER_WORD) * 2 + side.index();
        // SAFETY: start is below this exact immutable capacity, so its packed
        // row lies in this store and its one-based code fits u32.
        let position =
            unsafe { num::NonZero::<u32>::new_unchecked((start / ENTRIES_PER_WORD) as u32 + 1) };
        // SAFETY: the bound above and retained store borrow admit this exact row.
        let first =
            bitmap::raw::Row::from_source(unsafe { depot::raw::Proof::new((self, position)) });
        // SAFETY: the row retains this exact packed position inside the extent.
        let word = unsafe { self.base().get_unchecked(first.index()) };
        let current = word.get();
        let selected = current & SIDE_MASKS[side.index()] & (usize::MAX << shift);
        let (row, current, bits) = match num::NonZero::<usize>::new(selected) {
            Some(bits) => (first, current, bits),
            None => {
                let row = bitmap::Access::find(self, side, first.index() + 1)?;
                // SAFETY: the row retains this exact packed position inside the extent.
                let current = unsafe { self.base().get_unchecked(row.index()) }.get();
                // SAFETY: the found row proves this exact packed word holds a set
                // bit for `side`, so its side mask is nonzero.
                let bits =
                    unsafe { num::NonZero::new_unchecked(current & SIDE_MASKS[side.index()]) };
                (row, current, bits)
            }
        };
        let bit = bits.trailing_zeros() as usize;
        self.publish::<false>(row, side, current, current & !(1usize << bit));
        let index = row.index() * ENTRIES_PER_WORD + bit / 2;
        self.cursor(side)
            .set(if index + 1 == self.cells.extent().capacity() {
                0
            } else {
                index as u32 + 1
            });
        // SAFETY: the checked domain keeps the index below the extent capacity, so the increment cannot wrap.
        let code = unsafe { num::NonZero::<u32>::new_unchecked(index as u32 + 1) };
        Some(DynamicIndex(code))
    }
}

const _: () = {
    assert!(WORD_BITS == 64);
    assert!(!mem::needs_drop::<cell::Cell<usize>>());
    assert!(mem::size_of::<Store>() == 4 * mem::size_of::<usize>());
};

pub(crate) fn activate<'app, 'd: 'app, D, Report: event::Report<Event = crate::Reported>>(
    core: &mut scope::Core<
        '_,
        'd,
        modes::App<'_, 'app, 'd, D, impl lending::raw::Project<App = D>>,
        Report,
    >,
    mut root: Option<(&Slot<'d, routes::Wake>, &mut Readiness)>,
) where
    D: executor::raw::App<'d>,
{
    let scope::Core { driver, turn, mode } = core;
    let owner = driver.driver_ref();
    let access = Access::new(&owner);
    let arena = owner.ready().arena();
    let set = &arena.ready;
    let work = turn.turn();
    let mut budget = turn.ready_budget();
    for _ in 0..2 {
        let Some(side) = set.start() else { break };
        if let Some(take) = budget.take()
            && let Some(mut index) = set.store.next(side)
        {
            take.commit();
            set.store.state().draining(side);
            loop {
                let header = arena.entries.slots.header();
                let target = if index.get() < header.descriptors.count().get() {
                    // SAFETY: this index is inside the admitted native descriptor prefix.
                    let slot = unsafe { indices::SlotIndex::encode(index.raw()) };
                    arena.descriptors.target_at(slot)
                } else {
                    Some(
                        arena
                            .entries
                            .slots
                            .resident(key::Local(index.0))
                            .payload()
                            .dispatch(),
                    )
                };
                if let Some(target) = target {
                    let target = route::Erased::new(target, access.driver);
                    if D::WAKE_ROUTES.has_route(target.route()) {
                        // SAFETY: this target belongs to this exact installed pinned root.
                        let _ = unsafe {
                            D::activate(
                                lending::raw::Project::exclusive(
                                    mode.token.pin_mut(mode.stored).project().app,
                                ),
                                target,
                                work.reborrow(),
                                &mut **driver,
                            )
                        };
                    }
                }
                let Some(take) = budget.take() else { break };
                let Some(next) = set.store.next(side) else {
                    break;
                };
                take.commit();
                index = next;
            }
        } else {
            set.pause(side);
            break;
        }
        set.pause(side);
        if let Some((slot, observed)) = root.as_mut()
            && let Readiness::Ready = slot.take()
        {
            **observed = Readiness::Ready;
        }
        if budget.remaining() == 0 {
            break;
        }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
enum Side {
    A,
    B,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Phase {
    Idle,
    Draining,
    Paused(Side),
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(u8)]
enum Mode {
    IdleA,
    IdleB,
    DrainingB,
    DrainingA,
    PausedB,
    PausedA,
}

struct State {
    mode: cell::Cell<Mode>,
}

impl Side {
    const fn index(self) -> usize {
        match self {
            Self::A => 0,
            Self::B => 1,
        }
    }

    const fn other(self) -> Self {
        match self {
            Self::A => Self::B,
            Self::B => Self::A,
        }
    }
}

impl State {
    const fn new() -> Self {
        Self {
            mode: cell::Cell::new(Mode::IdleA),
        }
    }

    fn active(&self) -> Side {
        if self.mode.get() as u8 & 1 == 0 {
            Side::A
        } else {
            Side::B
        }
    }

    fn phase(&self) -> Phase {
        match self.mode.get() {
            Mode::IdleA | Mode::IdleB => Phase::Idle,
            Mode::DrainingA | Mode::DrainingB => Phase::Draining,
            Mode::PausedA => Phase::Paused(Side::A),
            Mode::PausedB => Phase::Paused(Side::B),
        }
    }

    fn idle(&self, active: Side) {
        self.mode.set(match active {
            Side::A => Mode::IdleA,
            Side::B => Mode::IdleB,
        });
    }

    fn draining(&self, side: Side) {
        self.mode.set(match side {
            Side::A => Mode::DrainingA,
            Side::B => Mode::DrainingB,
        });
    }

    fn paused(&self, side: Side) {
        self.mode.set(match side {
            Side::A => Mode::PausedA,
            Side::B => Mode::PausedB,
        });
    }
}

const _: () = assert!(mem::size_of::<State>() == 1);
