use crate::conn::{
    self,
    machine::storage::{capacity, compact},
    output::delivery,
    wire::crypto::tx::{
        self,
        stores::{Entry, Flight, Key, Phase, Status, phases},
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
pub(in crate::conn) use prepared::Prepared;
use std::{marker, mem, num};

mod occupied;
mod prepared;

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
    pub(in crate::conn::wire::crypto::tx::stores) fn acknowledge(
        &mut self,
        handle: delivery::CryptoKey,
        ready: &mut tx::Ready,
        flights: &mut tx::Flights,
    ) -> Option<conn::Epoch> {
        let entry = Occupied(self.entries.entry_mut(handle.index())?);
        if entry.key() != handle {
            return None;
        }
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
        let key = entry.key();
        // SAFETY: this original occupied flight selects its epoch's queue;
        // both loans remain held until detachment and acknowledgement commit.
        let member = unsafe {
            keyed::Slot::from_source(depot::raw::Proof::new(Slot {
                entry,
                source: epoch.bind_mut(&mut flights.chains),
                target: (),
            }))
        };
        let next = member.successor().map(|live| Slot::project(live).0);
        member.remove().release();
        if *epoch.bind(&flights.probes) == Some(key) {
            *epoch.bind_mut(&mut flights.probes) = next;
        }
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
        while let Some(key) = epoch.bind(&self.order).head {
            Head {
                slots: self,
                key,
                epoch,
            }
            .remove();
        }
    }

    pub(in crate::conn::wire::crypto::tx::stores) fn reclaim(
        &mut self,
        epoch: conn::Epoch,
    ) -> Option<u64> {
        let mut end = None;
        while let Some(key) = epoch.bind(&self.order).head {
            let head = Head {
                slots: self,
                key,
                epoch,
            };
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

impl tx::Tx {
    pub(in crate::conn) fn lose(&mut self, handle: delivery::CryptoKey) {
        let deliveries = &mut self.deliveries;
        let Some(slot) = deliveries.slots.entries.entry_mut(handle.index()) else {
            return;
        };
        let mut entry = Occupied(slot);
        if entry.key() != handle {
            return;
        }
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
                source: epoch.bind_mut(&mut deliveries.flights.chains),
                target: (epoch.bind_mut(&mut deliveries.ready.0), marker::PhantomData),
            }))
        };
        let cursor = epoch.bind_mut(&mut deliveries.flights.probes);
        if *cursor == Some(handle) {
            *cursor = member.successor().map(|live| Slot::project(live).0);
        }
        member.transfer().release();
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
        let live = unsafe { depot::raw::Proof::<_, Initialized<Flight>>::new((&owner.entry.0, index)) };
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
    fn append(mut self, flights: &mut tx::Flights) -> delivery::CryptoKey {
        let key = self.entry.key();
        if let Some(tail) = self.order.tail {
            let live = index::Access::into_live(Neighbor {
                entry: &mut self.entry,
                key: tail,
            });
            let (owner, index) = live.into_inner();
            let live = unsafe { depot::raw::Proof::<_, Initialized<P>>::new((&mut owner.entry.0, index)) };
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
