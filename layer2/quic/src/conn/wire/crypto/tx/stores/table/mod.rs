use crate::conn::wire::crypto::tx::commit;
use crate::conn::{
    self,
    life::options::capacity,
    machine::storage::compact,
    wire::crypto::tx::{
        self,
        stores::{Acknowledged, Entry, Flight, Key, Phase, Status, phases},
    },
};
use o3::depot;
use o3::depot::index::Initialized;
use o3::{
    alloc,
    base::num::Generation,
    depot::{
        capacity::Count,
        index,
        queue::{indexed::keyed, links},
    },
};
use occupied::Occupied;
use std::{marker, mem, num};

mod occupied;
pub(in crate::conn) mod prepared;

enum Delivery {}

pub(in crate::conn::wire::crypto::tx) struct Slots {
    entries: compact::Table<Entry, Generation, Delivery>,
    order: [Ends; 3],
}

/// Exact endpoints of one epoch's order chain. Both are empty together;
/// only insertion and head removal can change this pair.
#[derive(Clone, Copy)]
struct Ends {
    head: Option<Key>,
    tail: Option<Key>,
}

impl Ends {
    const EMPTY: Self = Self {
        head: None,
        tail: None,
    };
}

struct Head<'a> {
    slots: &'a mut Slots,
    key: Key,
    epoch: conn::Epoch,
}

struct Fresh<'a, P = ()> {
    entry: Occupied<'a, P>,
    order: &'a mut Ends,
}

struct Neighbor<'b, 'a, P> {
    entry: &'b mut Occupied<'a, P>,
    key: Key,
}

impl Slots {
    fn entry(&mut self, handle: Key) -> Option<Occupied<'_>> {
        let entry = Occupied(self.entries.entry_mut(handle.index())?);
        (entry.key() == handle).then_some(entry)
    }

    fn head(&mut self, epoch: conn::Epoch) -> Option<Head<'_>> {
        let key = epoch.bind(&self.order).head?;
        Some(Head {
            slots: self,
            key,
            epoch,
        })
    }

    pub(in crate::conn::wire::crypto::tx::stores) fn acknowledge(
        &mut self,
        handle: Key,
        ready: &mut tx::Ready,
        flights: &mut tx::Flights,
    ) -> Option<conn::Epoch> {
        let entry = self.entry(handle)?;
        let epoch = entry.get().epoch;
        match entry.get().status.phase() {
            Phase::Acknowledged => return None,
            Phase::Queued => {
                // SAFETY: the native generation still names the acknowledged
                // bytes; Queued owns this epoch's ready membership exclusively.
                unsafe {
                    keyed::Slot::from_source(depot::raw::Proof::new(Slot {
                        entry,
                        source: epoch.bind_mut(&mut ready.0),
                        target: (),
                    }))
                }
                .remove()
                .release();
                return Some(epoch);
            }
            Phase::InFlight => {}
        }
        // SAFETY: this original occupied flight selects its epoch's queue;
        // both loans remain held until detachment and acknowledgement commit.
        let member = unsafe {
            keyed::Slot::from_source(depot::raw::Proof::new(Slot {
                entry,
                source: epoch.bind_mut(&mut flights.chains),
                target: (),
            }))
        };
        let cursor = epoch.bind_mut(&mut flights.probes);
        if *cursor == Some(handle) {
            *cursor = member.successor().map(|live| Slot::project(live).0);
        }
        member.remove().release();
        Some(epoch)
    }

    pub(in crate::conn::wire::crypto::tx::stores) fn try_new(
        limit: capacity::Capacity<capacity::Crypto>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: compact::Table::try_new(Count::new(limit.as_u32()))?,
            order: [Ends::EMPTY; 3],
        })
    }

    pub(in crate::conn::wire::crypto::tx::stores) fn clear(&mut self, epoch: conn::Epoch) {
        while let Some(head) = self.head(epoch) {
            head.remove();
        }
    }

    pub(in crate::conn::wire::crypto::tx::stores) fn reclaim(
        &mut self,
        epoch: conn::Epoch,
    ) -> Option<u64> {
        let mut end = None;
        while let Some(head) = self.head(epoch) {
            let Some(offset) = head.reclaim() else {
                break;
            };
            end = Some(offset);
        }
        end
    }

    pub(in crate::conn::wire::crypto::tx::stores) fn project<P>(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<P>>,
    ) -> (Key, &Entry) {
        let (slots, index) = live.into_inner();
        let live = unsafe { depot::raw::Proof::<_, Initialized<P>>::new((&slots.entries, index)) };
        let (key, entry) = compact::Table::project(live);
        (
            Key::from_parts(key.index() as u16, key.generation().get()),
            entry,
        )
    }
}

struct Slot<'q, 'a, P = (), T = ()> {
    entry: Occupied<'a, P>,
    source: &'q mut keyed::Fifo<Key, Flight>,
    target: T,
}

type Routed<Q> = marker::PhantomData<fn(Q) -> Q>;
type Transfer<'q, 'a, Q, P = ()> = Slot<'q, 'a, P, (&'q mut keyed::Fifo<Key, Flight>, Routed<Q>)>;

impl<P, T> Slot<'_, '_, P, T> {
    fn project(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<Flight>>,
    ) -> (Key, &Entry) {
        let (owner, index) = live.into_inner();
        let live =
            unsafe { depot::raw::Proof::<_, Initialized<Flight>>::new((&owner.entry.0, index)) };
        let (key, entry) = compact::Occupied::project(live);
        (
            Key::from_parts(key.index() as u16, key.generation().get()),
            entry,
        )
    }
}

// SAFETY: the occupied entry and its epoch's source FIFO retain their exclusive
// loans throughout every projection and consuming membership transition.
unsafe impl<P, T> depot::raw::KeyOwner<Flight> for Slot<'_, '_, P, T> {
    type Key = Key;
    type Fifo = keyed::Fifo<Key, Flight>;

    fn parts(&self) -> (Key, &keyed::Link<Key, Flight>) {
        (self.entry.key(), &self.entry.get().flight)
    }

    fn fifo(&self) -> &keyed::Fifo<Key, Flight> {
        self.source
    }

    fn link(
        live: depot::raw::Proof<(&Self, links::Index), Initialized<Flight>>,
    ) -> &keyed::Link<Key, Flight> {
        &Self::project(live).1.flight
    }
}

// SAFETY: detachment consumes source membership. The same occupied entry and
// its distinct destination FIFO stay exclusively borrowed through insertion.
unsafe impl<'q, 'a, Q, P> depot::raw::KeyRoute<Flight> for Transfer<'q, 'a, Q, P> {
    type Target = Slot<'q, 'a, P, Routed<Q>>;

    unsafe fn route(self) -> Self::Target {
        let (source, target) = self.target;
        Slot {
            entry: self.entry,
            source,
            target,
        }
    }
}

// SAFETY: this transition is consumed once after insertion in the ready queue.
unsafe impl<P> depot::raw::KeyFinish<true, Flight> for Slot<'_, '_, P, Routed<tx::Ready>> {
    type Output = ();

    unsafe fn finish(mut self) {
        self.entry.get_mut().status = Status::queued();
    }
}

// SAFETY: membership in the destination flight queue is consumed with the slot.
unsafe impl<P> depot::raw::KeyFinish<true, Flight> for Slot<'_, '_, P, Routed<tx::Flights>> {
    type Output = ();

    unsafe fn finish(mut self) {
        self.entry.get_mut().status = Status::flight(num::NonZero::<u16>::MIN);
    }
}

// SAFETY: acknowledgement consumes vacancy and the same occupied slot exactly once.
unsafe impl<P> depot::raw::KeyFinish<false, Flight> for Slot<'_, '_, P> {
    type Output = ();

    unsafe fn finish(mut self) {
        self.entry.get_mut().status = Status::acknowledged();
    }
}

// SAFETY: releasing membership retains the exact occupied slot and original table.
unsafe impl<'a, P> depot::raw::KeyFinish<true, Flight> for Slot<'_, 'a, P> {
    type Output = Occupied<'a, P>;
    unsafe fn finish(self) -> Self::Output {
        self.entry
    }
}

impl Head<'_> {
    fn reclaim(self) -> Option<u64> {
        let live = index::Access::read(&self);
        let (head, index) = live.into_inner();
        let live = unsafe { depot::raw::Proof::<_, Initialized<()>>::new((&*head.slots, index)) };
        if !matches!(Slots::project(live).1.status.phase(), Phase::Acknowledged) {
            return None;
        }
        Some(self.remove())
    }

    fn remove(self) -> u64 {
        let live = index::Access::into_live(self);
        let (head, index) = live.into_inner();
        let live = unsafe {
            depot::raw::Proof::<_, Initialized<()>>::new((
                (
                    &mut head.slots.entries,
                    head.epoch.bind_mut(&mut head.slots.order),
                ),
                index,
            ))
        };
        let (entry, order) = compact::Table::take(live);
        order.head = entry.order_next;
        if order.head.is_none() {
            order.tail = None;
        }
        entry.record.end()
    }
}

// SAFETY: the order root and native table remain exclusively owned by Head;
// only consuming this head can advance the root or remove the slot.
unsafe impl depot::raw::Source for Head<'_> {
    type Key = links::Index;
    fn key(&self) -> Self::Key {
        unsafe { <links::Index as depot::raw::Word>::from_offset(self.key.index() as usize) }
    }
}

impl<P> Fresh<'_, P> {
    fn append(mut self, flights: &mut tx::Flights) -> Key {
        let key = self.entry.key();
        if let Some(tail) = self.order.tail {
            let live = index::Access::into_live(Neighbor {
                entry: &mut self.entry,
                key: tail,
            });
            let (owner, index) = live.into_inner();
            let live =
                unsafe { depot::raw::Proof::<_, Initialized<P>>::new((&mut owner.entry.0, index)) };
            compact::Occupied::update(live).order_next = Some(key);
        } else {
            self.order.head = Some(key);
        }
        self.order.tail = Some(key);
        let epoch = self.entry.get().epoch;
        // SAFETY: fresh insertion retains the original detached slot through
        // order linkage and insertion into its epoch's flight queue.
        unsafe {
            keyed::Slot::from_source(depot::raw::Proof::new(Slot {
                entry: self.entry,
                source: epoch.bind_mut(&mut flights.chains),
                target: (),
            }))
        }
        .push::<false>();
        key
    }
}

// SAFETY: only the retained order endpoint constructs this neighbor; the native
// occupied guard keeps its exact table, generation, and initialization alive.
unsafe impl<P> depot::raw::Source<P> for Neighbor<'_, '_, P> {
    type Key = links::Index;
    fn key(&self) -> Self::Key {
        unsafe { <links::Index as depot::raw::Word>::from_offset(self.key.index() as usize) }
    }
}

const _: () = {
    assert!(mem::size_of::<Occupied<'static>>() == 16);
    assert!(mem::size_of::<Transfer<'static, 'static, tx::Flights>>() == 32);
    assert!(mem::size_of::<Transfer<'static, 'static, tx::Ready>>() == 32);
    assert!(mem::size_of::<Slot<'static, 'static>>() == 24);
    assert!(mem::size_of::<Slot<'static, 'static, (), Routed<tx::Flights>>>() == 24);
    assert!(mem::size_of::<Slot<'static, 'static, (), Routed<tx::Ready>>>() == 24);
};

/// Owns CRYPTO generations and the epoch-selected flight topology.
/// In-flight entries have one link; removal detaches it before generation reuse.
pub(in crate::conn) struct Set {
    pub(super) slots: Slots,
    pub(in crate::conn::wire::crypto::tx::stores) ready: tx::Ready,
    pub(in crate::conn::wire::crypto::tx::stores) flights: tx::Flights,
}

struct View<'a> {
    owner: &'a Set,
    fifo: &'a keyed::Fifo<Key, Flight>,
}

pub(super) struct Probe<'a> {
    pub(super) owner: &'a Set,
    pub(super) key: Key,
}

impl<'a> View<'a> {
    fn first(owner: &'a Set, fifo: &'a keyed::Fifo<Key, Flight>) -> Option<(Key, &'a Entry)> {
        let live = keyed::Fifo::first(Self { owner, fifo })?;
        let (view, index) = live.into_inner();
        let live = unsafe {
            depot::raw::Proof::<_, index::Initialized<Flight>>::new((&view.owner.slots, index))
        };
        Some(Slots::project(live))
    }
}

// SAFETY: the original Set permanently pairs these epoch FIFOs with its slots;
// the immutable owner loan prevents queue mutation, removal, and generation reuse.
unsafe impl depot::raw::KeySource<Flight> for View<'_> {
    type Key = Key;
    fn fifo(&self) -> &keyed::Fifo<Key, Flight> {
        self.fifo
    }
}

// SAFETY: only Set's retained flight cursor constructs Probe. The exact entry
// has an initialized InFlight payload. Every removal or transfer requires an
// exclusive Set loan and advances this cursor before another Probe can exist.
unsafe impl depot::raw::Source<tx::Flights> for Probe<'_> {
    type Key = links::Index;
    fn key(&self) -> Self::Key {
        unsafe { <links::Index as depot::raw::Word>::from_offset(self.key.index() as usize) }
    }
}

impl Set {
    pub(in crate::conn::wire::crypto::tx) fn try_new(
        limit: capacity::Capacity<capacity::Crypto>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: Slots::try_new(limit)?,
            ready: tx::Ready::new(),
            flights: tx::Flights::new(),
        })
    }

    pub(in crate::conn::wire::crypto::tx) fn has_ready(&self, epoch: conn::Epoch) -> bool {
        !epoch.bind(&self.ready.0).is_empty()
    }

    pub(in crate::conn::wire::crypto::tx) fn ready(
        &self,
        epoch: conn::Epoch,
    ) -> Option<(Key, tx::Crypto)> {
        let (key, entry) = View::first(self, epoch.bind(&self.ready.0))?;
        Some((key, entry.record))
    }

    pub(in crate::conn::wire::crypto::tx) fn probe(
        &self,
        epoch: conn::Epoch,
    ) -> Option<tx::Commit> {
        let key = (*epoch.bind(&self.flights.probes))?;
        let live = index::Access::into_live(Probe { owner: self, key });
        let (key, flight) = phases::InFlight::project(live);
        Some(tx::Commit(commit::State::Probe {
            key,
            record: flight.record(),
            carriers: flight.carriers().checked_add(1)?,
        }))
    }

    pub(in crate::conn::wire::crypto::tx) fn acknowledge(
        &mut self,
        handle: Key,
    ) -> Option<Acknowledged> {
        let epoch = self
            .slots
            .acknowledge(handle, &mut self.ready, &mut self.flights)?;
        Some(Acknowledged {
            epoch,
            reclaim: self.slots.reclaim(epoch),
        })
    }

    pub(in crate::conn::wire::crypto::tx) fn arm_probes(&mut self, epoch: conn::Epoch) {
        *epoch.bind_mut(&mut self.flights.probes) =
            View::first(self, epoch.bind(&self.flights.chains)).map(|entry| entry.0);
    }

    pub(in crate::conn::wire::crypto::tx) fn clear(&mut self, epoch: conn::Epoch) {
        self.ready.clear(epoch);
        self.flights.clear(epoch);
        self.slots.clear(epoch);
    }

    pub(in crate::conn) fn lose(&mut self, handle: Key) {
        let Some(mut entry) = self.slots.entry(handle) else {
            return;
        };
        let Some(flight) = phases::InFlight::new(entry.get()) else {
            return;
        };
        if let Some(carriers) = num::NonZero::new(flight.carriers().get() - 1) {
            entry.get_mut().status = Status::flight(carriers);
            return;
        }
        let epoch = entry.get().epoch;
        // SAFETY: the original occupied slot has one remaining flight carrier;
        // its epoch selects these disjoint queues in the same delivery owner.
        let member = unsafe {
            keyed::Slot::from_source(depot::raw::Proof::new(Transfer::<tx::Ready> {
                entry,
                source: epoch.bind_mut(&mut self.flights.chains),
                target: (epoch.bind_mut(&mut self.ready.0), marker::PhantomData),
            }))
        };
        let cursor = epoch.bind_mut(&mut self.flights.probes);
        if *cursor == Some(handle) {
            *cursor = member.successor().map(|live| Slot::project(live).0);
        }
        member.transfer().release();
    }
}

const _: () = {
    assert!(mem::size_of::<View<'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Option<View<'static>>>() == 2 * mem::size_of::<usize>());
};
