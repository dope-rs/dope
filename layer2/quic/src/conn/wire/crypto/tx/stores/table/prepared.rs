use crate::conn::{
    self,
    machine::storage::compact,
    wire::crypto::tx::{
        self, commit,
        stores::{self, table},
    },
};
use o3::depot;
use o3::depot::{
    index,
    queue::{indexed::keyed, links},
};
use std::num::NonZero;

/// Encoded CRYPTO selection retaining its unchanged transmission owner.
pub(in crate::conn) struct Selection<'tx> {
    pub(in crate::conn::wire::crypto::tx) tx: &'tx mut tx::Tx,
    pub(in crate::conn::wire::crypto::tx) commit: tx::Commit,
}

#[must_use]
pub(in crate::conn) struct Prepared<'tx> {
    tx: &'tx mut tx::Tx,
    allocation: Allocation,
}

enum Allocation {
    Ready(Ready),
    Probe(Probe),
    Insert {
        operation: Insert,
        kind: compact::raw::Vacancy,
    },
}

struct Root<'tx> {
    tx: &'tx mut tx::Tx,
    operation: Insert,
}

struct Ready {
    key: stores::Key,
    record: tx::Crypto,
}

struct Probe {
    key: stores::Key,
    carriers: NonZero<u16>,
}

enum Insert {
    Fresh {
        epoch: conn::Epoch,
        record: tx::Crypto,
    },
    Split {
        key: stores::Key,
        record: tx::Crypto,
        rest: tx::Crypto,
    },
}

struct Slot<'tx, P> {
    tx: &'tx mut tx::Tx,
    operation: P,
}

impl<'tx> Selection<'tx> {
    pub(in crate::conn) fn try_prepare(self) -> Result<Prepared<'tx>, Self> {
        let Self { tx, commit } = self;
        let insert = match commit.0 {
            commit::State::Ready {
                key,
                record,
                rest: None,
            } => {
                return Ok(Prepared {
                    tx,
                    allocation: Allocation::Ready(Ready { key, record }),
                });
            }
            commit::State::Probe { key, carriers, .. } => {
                return Ok(Prepared {
                    tx,
                    allocation: Allocation::Probe(Probe { key, carriers }),
                });
            }
            commit::State::Fresh { epoch, record } => Insert::Fresh { epoch, record },
            commit::State::Ready {
                key,
                record,
                rest: Some(rest),
            } => Insert::Split { key, record, rest },
        };
        match tx.deliveries.slots.entries.core.probe() {
            Some(kind) => Ok(Prepared {
                tx,
                allocation: Allocation::Insert {
                    operation: insert,
                    kind,
                },
            }),
            None => {
                let state = match insert {
                    Insert::Fresh { epoch, record } => commit::State::Fresh { epoch, record },
                    Insert::Split { key, record, rest } => commit::State::Ready {
                        key,
                        record,
                        rest: Some(rest),
                    },
                };
                Err(Self {
                    tx,
                    commit: tx::Commit(state),
                })
            }
        }
    }
}

impl Prepared<'_> {
    pub(in crate::conn) fn commit(self) -> stores::Key {
        let Self {
            tx,
            allocation: alloc,
        } = self;
        match alloc {
            Allocation::Ready(selected) => Slot {
                tx,
                operation: selected,
            }
            .send(),
            Allocation::Probe(selected) => Slot {
                tx,
                operation: selected,
            }
            .probe(),
            Allocation::Insert {
                operation: step,
                kind,
            } => {
                let root = Root {
                    tx,
                    operation: step,
                };
                let context = match root.operation {
                    Insert::Fresh { epoch, record } => {
                        (epoch, record, stores::Status::flight(NonZero::<u16>::MIN))
                    }
                    Insert::Split { key, rest, .. } => {
                        let source = Selected { tx: &*root.tx, key };
                        let live = index::Access::into_live(source);
                        let (source, index) = live.into_inner();
                        let live = unsafe {
                            depot::raw::Proof::<_, index::Initialized<Insert>>::new((
                                &source.tx.deliveries.slots,
                                index,
                            ))
                        };
                        (
                            table::Slots::project(live).1.epoch,
                            rest,
                            stores::Status::queued(),
                        )
                    }
                };
                let lease = unsafe {
                    compact::raw::Lease::new(&mut root.tx.deliveries.slots.entries.core, kind)
                };
                let index = lease.insert(context);
                let live = unsafe { depot::raw::Proof::new((root, index)) };
                live.into()
            }
        }
    }
}

struct Selected<'tx> {
    tx: &'tx tx::Tx,
    key: stores::Key,
}

// SAFETY: only the original selected operation under the retained root creates this projection.
unsafe impl depot::raw::Source<Insert> for Selected<'_> {
    type Key = links::Index;
    fn key(&self) -> Self::Key {
        unsafe { <links::Index as depot::raw::Word>::from_offset(self.key.index() as usize) }
    }
}

// SAFETY: the insertion leaf supplies this original root and its newly initialized slot.
unsafe impl depot::raw::Project<links::Index> for Root<'_> {
    type Output = stores::Key;

    unsafe fn project(self, index: links::Index) -> Self::Output {
        let slot = Slot {
            tx: &mut *self.tx,
            operation: index,
        };
        let live = index::Access::into_live(slot);
        let (slot, index) = live.into_inner();
        let table::Set {
            slots,
            ready,
            flights,
        } = &mut slot.tx.deliveries;
        let live = unsafe {
            depot::raw::Proof::<_, index::Initialized<Insert>>::new((
                (
                    &mut slots.entries,
                    (&mut slots.order, ready, flights, &mut slot.tx.bytes),
                ),
                index,
            ))
        };
        let (entry, (order, ready, flights, bytes)) = compact::Table::project_mut(live);
        let mut entry = table::Occupied(entry);
        let epoch = entry.get().epoch;
        match self.operation {
            Insert::Fresh { record, .. } => {
                let handle = table::Fresh {
                    entry,
                    order: epoch.bind_mut(order),
                }
                .append(flights);
                bytes.advance(epoch, record);
                handle
            }
            Insert::Split { key, record, .. } => {
                let added = entry.key();
                let source = Prior {
                    entry: &mut entry,
                    key,
                };
                let live = index::Access::into_live(source);
                let (source, index) = live.into_inner();
                let live = unsafe {
                    depot::raw::Proof::<_, index::Initialized<Insert>>::new((
                        &mut source.entry.0,
                        index,
                    ))
                };
                let prior = compact::Occupied::update(live);
                let next = prior.order_next;
                prior.order_next = Some(added);
                entry.get_mut().order_next = next;
                if next.is_none() {
                    epoch.bind_mut(order).tail = Some(added);
                }
                // SAFETY: insertion produced this vacant suffix in the original ready queue.
                unsafe {
                    keyed::Slot::from_source(depot::raw::Proof::new(table::Slot {
                        entry,
                        source: epoch.bind_mut(&mut ready.0),
                        target: (),
                    }))
                }
                .push::<false>();
                Slot {
                    tx: &mut *self.tx,
                    operation: Ready { key, record },
                }
                .send()
            }
        }
    }
}

struct Prior<'a, 'b> {
    entry: &'a mut table::Occupied<'b, Insert>,
    key: stores::Key,
}

// SAFETY: the selected prefix and inserted suffix remain in the same exclusively retained table.
unsafe impl depot::raw::Source<Insert> for Prior<'_, '_> {
    type Key = links::Index;
    fn key(&self) -> Self::Key {
        unsafe { <links::Index as depot::raw::Word>::from_offset(self.key.index() as usize) }
    }
}

// SAFETY: the insertion consumer retains this newly initialized index and owner.
unsafe impl depot::raw::Source<Insert> for Slot<'_, links::Index> {
    type Key = links::Index;
    fn key(&self) -> Self::Key {
        self.operation
    }
}

// SAFETY: this ready operation retains its original root, key, and byte range.
unsafe impl depot::raw::Source<Ready> for Slot<'_, Ready> {
    type Key = links::Index;
    fn key(&self) -> Self::Key {
        unsafe {
            <links::Index as depot::raw::Word>::from_offset(self.operation.key.index() as usize)
        }
    }
}

// SAFETY: this probe retains the native flight selection and checked carrier count.
unsafe impl depot::raw::Source<Probe> for Slot<'_, Probe> {
    type Key = links::Index;
    fn key(&self) -> Self::Key {
        unsafe {
            <links::Index as depot::raw::Word>::from_offset(self.operation.key.index() as usize)
        }
    }
}

impl Slot<'_, Ready> {
    fn send(self) -> stores::Key {
        let live = index::Access::into_live(self);
        let (slot, index) = live.into_inner();
        let table::Set {
            slots,
            ready,
            flights,
        } = &mut slot.tx.deliveries;
        let live = unsafe {
            depot::raw::Proof::<_, index::Initialized<Ready>>::new((
                (&mut slots.entries, (ready, flights, slot.operation)),
                index,
            ))
        };
        let (entry, (ready, flights, selected)) = compact::Table::project_mut(live);
        let epoch = entry.get().epoch;
        table::Occupied(entry).send(
            epoch.bind_mut(&mut ready.0),
            epoch.bind_mut(&mut flights.chains),
            selected.record,
        );
        selected.key
    }
}

impl Slot<'_, Probe> {
    fn probe(self) -> stores::Key {
        let live = index::Access::into_live(self);
        let (slot, index) = live.into_inner();
        let live = unsafe {
            depot::raw::Proof::<_, index::Initialized<Probe>>::new((
                (
                    &mut slot.tx.deliveries.slots.entries,
                    (&mut slot.tx.deliveries.flights, slot.operation),
                ),
                index,
            ))
        };
        let (entry, (flights, selected)) = compact::Table::project_mut(live);
        let epoch = entry.get().epoch;
        // SAFETY: the native probe selection retained this exact flight membership.
        let member = unsafe {
            keyed::Slot::from_source(depot::raw::Proof::new(table::Slot {
                entry: table::Occupied(entry),
                source: epoch.bind_mut(&mut flights.chains),
                target: (),
            }))
        };
        *epoch.bind_mut(&mut flights.probes) =
            member.successor().map(|live| table::Slot::project(live).0);
        member.release().get_mut().status = stores::Status::flight(selected.carriers);
        selected.key
    }
}

const _: () = {
    assert!(std::mem::size_of::<table::Occupied<'static, Ready>>() == 16);
    assert!(std::mem::size_of::<table::Occupied<'static, Probe>>() == 16);
    assert!(std::mem::size_of::<table::Occupied<'static, Insert>>() == 16);
    assert!(std::mem::size_of::<Option<table::Occupied<'static, Probe>>>() == 16);
};
