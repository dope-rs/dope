use crate::conn::{
    machine::storage::compact,
    wire::crypto::tx::{
        self,
        stores::{
            Entry, Key,
            table::{
                Epoch, Occupied,
                prepared::{Action, Insert},
                sealed::{Slot, key, occupied, read},
            },
        },
    },
};
use o3::depot::{self, index::Initialized};

#[must_use]
pub(in crate::conn) struct Prepared<'tx> {
    pub(in crate::conn::wire::crypto::tx::stores::table::prepared) tx: &'tx mut tx::Tx,
    pub(in crate::conn::wire::crypto::tx::stores::table::prepared) action: Action,
}

impl Prepared<'_> {
    pub(in crate::conn) fn commit(self) -> Key {
        let store = &mut self.tx.deliveries;
        match self.action {
            Action::Ready { key, record } => {
                // SAFETY: this selection retains the same queued record through commit.
                let entry = unsafe { occupied(&mut store.entries, key.slot()) };
                let epoch = entry.value().epoch;
                unsafe { transmit(entry, epoch.bind_mut(&mut store.epochs), record) };
                key
            }
            Action::Probe { key, carriers } => {
                // SAFETY: the retained probe selects its live flight and pre-admitted count.
                let entry = unsafe { occupied(&mut store.entries, key.slot()) };
                let topo = entry.value().epoch.bind_mut(&mut store.epochs);
                let member = unsafe {
                    Slot {
                        entry,
                        queue: &mut topo.flights,
                        target: (),
                    }
                    .member::<true>()
                };
                topo.probe = Slot::successor(&member);
                member.release().value_mut().carriers = carriers.get();
                key
            }
            Action::Insert {
                selection: step,
                vacancy,
            } => {
                let (epoch, record, carriers) = match step {
                    Insert::Fresh { epoch, record } => (epoch, record, 1),
                    Insert::Split { key, rest, .. } => {
                        // SAFETY: the selected split keeps this exact delivery slot live.
                        let entry = unsafe { read(&store.entries, key.slot()) }.1;
                        (entry.epoch, rest, 0)
                    }
                };
                // SAFETY: Prepared retains the unchanged table and its original vacancy.
                let lease = unsafe { compact::raw::Lease::new(&mut store.entries, vacancy) };
                let index = lease.insert((epoch, record, carriers));
                // SAFETY: insertion just initialized index in this exclusively held table.
                let mut entry = unsafe { occupied(&mut store.entries, index) };
                let added = key(&entry);
                let topo = epoch.bind_mut(&mut store.epochs);
                match step {
                    Insert::Fresh { .. } => {
                        if let Some(tail) = topo.tail {
                            // SAFETY: this epoch's order tail is live in the retained table.
                            unsafe { neighbor(&mut entry, tail) }.order_next = Some(added);
                        } else {
                            topo.head = Some(added);
                        }
                        topo.tail = Some(added);
                        // SAFETY: fresh insertion owns a detached slot and its epoch's flight queue.
                        unsafe {
                            Slot {
                                entry,
                                queue: &mut topo.flights,
                                target: (),
                            }
                            .member::<false>()
                        }
                        .push::<false>();
                        self.tx.bytes.advance(epoch, record);
                        added
                    }
                    Insert::Split { key, record, .. } => {
                        // SAFETY: the selected prefix and inserted suffix belong to this table.
                        let next = unsafe { neighbor(&mut entry, key) }
                            .order_next
                            .replace(added);
                        entry.value_mut().order_next = next;
                        if next.is_none() {
                            topo.tail = Some(added);
                        }
                        // SAFETY: the new suffix is detached, and the original prefix remains queued.
                        unsafe {
                            Slot {
                                entry,
                                queue: &mut topo.ready,
                                target: (),
                            }
                            .member::<false>()
                        }
                        .push::<false>();
                        let prefix = unsafe { occupied(&mut store.entries, key.slot()) };
                        unsafe { transmit(prefix, topo, record) };
                        key
                    }
                }
            }
        }
    }
}

/// # Safety
/// The retained order key names a distinct live entry in this occupied guard's table.
unsafe fn neighbor<'a>(entry: &'a mut Occupied<'_>, key: Key) -> &'a mut Entry {
    Occupied::update(unsafe { depot::raw::Proof::<_, Initialized<()>>::new((entry, key.slot())) })
}

/// # Safety
/// The selection owns this ready member and the disjoint flight queue of the same epoch.
unsafe fn transmit(mut entry: Occupied<'_>, topo: &mut Epoch, record: tx::Crypto) {
    entry.value_mut().record = record;
    unsafe {
        Slot {
            entry,
            queue: &mut topo.ready,
            target: &mut topo.flights,
        }
        .member()
    }
    .transfer()
    .release()
    .value_mut()
    .carriers = 1;
}
