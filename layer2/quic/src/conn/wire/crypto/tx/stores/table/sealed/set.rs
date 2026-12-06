use crate::conn::{
    self,
    life::options::capacity,
    wire::crypto::tx::{
        self, commit,
        stores::{
            Acknowledged, Entry, Key,
            table::{
                Entries, Epoch, Occupied, Queue,
                sealed::{Slot, View, key, occupied, read},
            },
        },
    },
};
use o3::{
    alloc,
    depot::{capacity::Count, queue::indexed::keyed},
};
use std::num::NonZero;

/// Owns the TLS delivery generations and each epoch's order, queues and probe cursor.
pub(in crate::conn) struct Set {
    pub(in crate::conn::wire::crypto::tx::stores::table) entries: Entries,
    pub(in crate::conn::wire::crypto::tx::stores::table) epochs: [Epoch; 3],
}

impl Set {
    pub(in crate::conn::wire::crypto::tx) fn try_new(
        limit: capacity::Capacity<capacity::Crypto>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            entries: Entries::try_new(Count::new(limit.as_u32()))?,
            epochs: [const { Epoch::new() }; 3],
        })
    }

    pub(in crate::conn::wire::crypto::tx) fn has_ready(&self, epoch: conn::Epoch) -> bool {
        !epoch.bind(&self.epochs).ready.is_empty()
    }

    pub(in crate::conn::wire::crypto::tx) fn ready(
        &self,
        epoch: conn::Epoch,
    ) -> Option<(Key, tx::Crypto)> {
        let (key, entry) = self.first::<false>(epoch)?;
        Some((key, entry.record))
    }

    pub(in crate::conn::wire::crypto::tx) fn arm_probes(&mut self, epoch: conn::Epoch) {
        epoch.bind_mut(&mut self.epochs).probe = self.first::<true>(epoch).map(|entry| entry.0);
    }

    pub(in crate::conn::wire::crypto::tx) fn probe(
        &self,
        epoch: conn::Epoch,
    ) -> Option<commit::Commit> {
        let (key, entry) = self.probed(epoch)?;
        Some(commit::Commit(commit::State::Probe {
            key,
            record: entry.record,
            carriers: NonZero::new(entry.carriers.wrapping_add(1))?,
        }))
    }

    pub(in crate::conn::wire::crypto::tx) fn acknowledge(
        &mut self,
        handle: Key,
    ) -> Option<Acknowledged> {
        let epoch = self.detach(handle)?;
        Some(Acknowledged {
            epoch,
            reclaim: self.drain::<true>(epoch),
        })
    }

    pub(in crate::conn::wire::crypto::tx) fn clear(&mut self, epoch: conn::Epoch) {
        let topo = epoch.bind_mut(&mut self.epochs);
        topo.ready = Queue::new();
        topo.flights = Queue::new();
        topo.probe = None;
        self.drain::<false>(epoch);
    }
}

impl Set {
    pub(super) fn first<const FLIGHT: bool>(&self, epoch: conn::Epoch) -> Option<(Key, &Entry)> {
        let topo = epoch.bind(&self.epochs);
        let view = View {
            entries: &self.entries,
            queue: if FLIGHT { &topo.flights } else { &topo.ready },
        };
        let (view, index) = keyed::Fifo::first(view)?.into_inner();
        // SAFETY: the retained original queue admitted this initialized front.
        Some(unsafe { read(view.entries, index) })
    }

    pub(super) fn probed(&self, epoch: conn::Epoch) -> Option<(Key, &Entry)> {
        let key = epoch.bind(&self.epochs).probe?;
        // SAFETY: removal and transfer advance this cursor before the live flight can retire.
        Some((key, unsafe { read(&self.entries, key.slot()) }.1))
    }

    pub(super) fn detach(&mut self, handle: Key) -> Option<conn::Epoch> {
        let entry = Occupied::at(&mut self.entries, handle.index())?;
        if key(&entry) != handle {
            return None;
        }
        let epoch = entry.value().epoch;
        let topo = epoch.bind_mut(&mut self.epochs);
        let slot = if entry.value().carriers == 0 {
            if !entry.value().flight.is_linked(handle) {
                return None;
            }
            // SAFETY: zero carriers and a linked hook select this epoch's ready queue.
            unsafe {
                Slot {
                    entry,
                    queue: &mut topo.ready,
                    target: (),
                }
                .member::<true>()
            }
        } else {
            // SAFETY: a positive carrier count proves this slot's flight membership.
            let member = unsafe {
                Slot {
                    entry,
                    queue: &mut topo.flights,
                    target: (),
                }
                .member()
            };
            Slot::advance(&member, &mut topo.probe, handle);
            member
        };
        slot.remove().release().value_mut().carriers = 0;
        Some(epoch)
    }

    pub(super) fn drain<const ACKNOWLEDGED: bool>(&mut self, epoch: conn::Epoch) -> Option<u64> {
        let topo = epoch.bind_mut(&mut self.epochs);
        let mut end = None;
        while let Some(key) = topo.head {
            // SAFETY: only this loop or insertion can change the retained order head.
            let entry = unsafe { occupied(&mut self.entries, key.slot()) };
            if ACKNOWLEDGED && entry.value().flight.is_linked(key) {
                break;
            }
            let removed = entry.remove();
            end = Some(removed.record.end());
            topo.head = removed.order_next;
            if topo.head.is_none() {
                topo.tail = None;
            }
        }
        end
    }

    pub(in crate::conn) fn lose(&mut self, handle: Key) {
        let Some(mut entry) = Occupied::at(&mut self.entries, handle.index()) else {
            return;
        };
        if key(&entry) != handle || entry.value().carriers == 0 {
            return;
        }
        let carriers = entry.value().carriers - 1;
        if carriers != 0 {
            entry.value_mut().carriers = carriers;
            return;
        }
        let topo = entry.value().epoch.bind_mut(&mut self.epochs);
        // SAFETY: the final carrier owns flight membership and this epoch's ready destination.
        let member = unsafe {
            Slot {
                entry,
                queue: &mut topo.flights,
                target: &mut topo.ready,
            }
            .member()
        };
        Slot::advance(&member, &mut topo.probe, handle);
        member.transfer().release().value_mut().carriers = 0;
    }
}

const _: () = assert!(size_of::<Set>() == 18 * size_of::<usize>());
