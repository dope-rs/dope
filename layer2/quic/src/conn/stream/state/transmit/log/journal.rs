use crate::conn::output::delivery;
use crate::conn::stream::state::transmit::{self, queue};
use crate::conn::{
    machine::storage::{self, capacity, compact},
    stream::state::transmit::log,
};
use crate::stream::outbound;
use o3::depot::{
    self,
    arena::slab::key::Generation,
    capacity::{Count, Reason},
    queue::links,
};
use std::mem;

pub(super) struct ProbeQueue {
    pub(super) chain: links::raw::Chain,
    pub(super) cursor: Option<log::Position>,
}

pub(super) struct Queues {
    pub(super) retry: links::raw::Chain,
    pub(super) reclaim: links::raw::Chain,
    pub(super) probe: ProbeQueue,
}

pub(super) struct Ledger {
    pub(super) active: u16,
    pub(super) limit: u16,
}

pub(in crate::conn) enum Entry {
    Fresh {
        owner: queue::Handle,
        written: outbound::Written,
    },
    Retry(log::Retry),
    Probe(log::Probe),
}

pub(in crate::conn::stream::state::transmit) enum Insert {}

#[derive(Debug)]
pub(in crate::conn) enum ReserveError {
    Capacity { reason: Reason, records: usize },
    Credit { sent: u64, additional: u64 },
}

pub(in crate::conn) fn reserve(
    state: &mut transmit::State<'_>,
    entries: &[Entry],
) -> Result<(usize, u64), ReserveError> {
    let mut pending = state.map.pending();
    let mut sent = state.peer.total_sent();
    let mut count = 0;
    for entry in entries {
        if let Entry::Fresh { written, .. } = entry {
            let bytes = usize::from(written.len());
            pending -= bytes;
            let extra = bytes as u64;
            let Some(next) = sent.checked_add(extra) else {
                return Err(ReserveError::Credit {
                    sent,
                    additional: extra,
                });
            };
            sent = next;
            count += 1;
        }
    }
    if let Err(reason) = state.deliveries.try_grow(count) {
        return Err(ReserveError::Capacity {
            reason,
            records: count,
        });
    }
    Ok((pending, sent))
}

impl Ledger {
    fn new(limit: capacity::Capacity<capacity::Stream>) -> Self {
        Self {
            active: 0,
            limit: limit.get(),
        }
    }

    fn has_room(&self, count: usize) -> bool {
        usize::from(self.active)
            .checked_add(count)
            .is_some_and(|active| active <= usize::from(self.limit))
    }
}

/// Fixed-capacity owner for stream records whose bytes remain retained.
/// Cancellation invalidates a group in O(1); nodes remain reachable until
/// ACK/loss while becoming immediately eligible for generation-safe reuse.
pub(in crate::conn) struct Journal {
    pub(super) nodes: compact::raw::Core<log::Node, Generation<{ u32::MAX }>>,
    pub(super) groups: compact::raw::Core<log::Group, Generation<{ u32::MAX }>>,
    pub(super) queues: Queues,
    pub(super) ledger: Ledger,
    pub(super) retry_work: log::RetryLedger,
}

impl Journal {
    pub(in crate::conn) fn new(capacity: capacity::Capacity<capacity::Stream>) -> Self {
        let ledger = Ledger::new(capacity);
        Self {
            nodes: compact::raw::Core::empty(Count::new(capacity.as_u32())),
            groups: compact::raw::Core::empty(Count::new(capacity.as_u32())),
            queues: Queues {
                retry: links::raw::Chain::new(),
                reclaim: links::raw::Chain::new(),
                probe: ProbeQueue {
                    chain: links::raw::Chain::new(),
                    cursor: None,
                },
            },
            ledger,
            retry_work: log::RetryLedger::default(),
        }
    }

    pub(in crate::conn) fn has_room(&self, needed: usize) -> bool {
        self.ledger.has_room(needed)
    }

    fn try_grow(&mut self, upper: usize) -> Result<(), Reason> {
        if !self.ledger.has_room(upper) {
            return Err(Reason::Full);
        }
        while self.groups.available().get() < upper {
            let Some(head) = self.queues.reclaim.first() else {
                return Err(Reason::Full);
            };
            unsafe { log::raw::reclaim::<true>(self, head) };
        }
        while self.nodes.available().get() < upper {
            let Some(head) = self.queues.reclaim.first() else {
                return Err(Reason::Full);
            };
            unsafe { log::raw::reclaim::<false>(self, head) };
        }
        let count = Count::new(upper as u32);
        let limit = Count::new(u32::from(self.ledger.limit));
        let groups = unsafe { self.groups.try_grow(count, limit) }?;
        let nodes = unsafe { self.nodes.try_grow(count, limit) }?;
        if let Some(spare) = groups {
            unsafe { self.groups.replace(spare) };
        }
        if let Some(spare) = nodes {
            unsafe { self.nodes.replace(spare) };
        }
        Ok(())
    }

    pub(in crate::conn) fn resident(&self) -> usize {
        (self.nodes.capacity().get()
            * compact::raw::Core::<log::Node, Generation<{ u32::MAX }>>::SLOT_SIZE)
            .saturating_add(
                self.groups.capacity().get()
                    * compact::raw::Core::<log::Group, Generation<{ u32::MAX }>>::SLOT_SIZE,
            )
    }

    pub(in crate::conn) fn has_retry(&self) -> bool {
        !self.retry_work.is_empty()
    }

    pub(in crate::conn) fn has_floor(&self, bytes: usize, minimum: usize) -> bool {
        self.retry_work.has_floor(bytes, minimum)
    }

    pub(in crate::conn) fn arm_probes(&mut self) {
        let Some(scan) = log::raw::Scan::<true>::first(self) else {
            self.queues.probe.cursor = None;
            return;
        };
        self.queues.probe.cursor = Some(scan.get().0);
    }

    pub(in crate::conn) fn probe_work(&self) -> log::ProbeWork {
        log::ProbeWork {
            cursor: self.queues.probe.cursor,
        }
    }

    pub(in crate::conn) fn cancel(&mut self, key: storage::Key<log::GroupTag>) {
        let Some(value) = self.groups.get(key.index(), key.generation()) else {
            return;
        };
        if value.active {
            let group = unsafe { depot::raw::Proof::new((&mut self.groups, key)) };
            log::raw::cancel(
                group,
                &self.nodes,
                &mut self.queues,
                &mut self.ledger,
                &mut self.retry_work,
            );
        }
    }

    pub(in crate::conn) fn lose(&mut self, handle: delivery::StreamKey) {
        let Some(value) = self.nodes.get(handle.index(), handle.generation()) else {
            return;
        };
        let parent = value.group;
        let mut node = unsafe { depot::raw::Proof::new((&mut self.nodes, handle)) };
        let mut group = unsafe { depot::raw::Proof::new((&mut self.groups, parent)) };
        if compact::raw::read(&node).is_acked(*node.key()) {
            return;
        }
        if !compact::raw::read(&group).active {
            log::raw::remove_node::<false>(
                node,
                &mut group,
                &mut self.queues,
                &mut self.ledger,
                &mut self.retry_work,
            );
            log::raw::retire_group(group, &self.queues);
            return;
        }
        let value = compact::raw::read(&node);
        if value.carriers == 0 || !value.delivery.is_linked(log::raw::index(*node.key()).get()) {
            return;
        }
        if value.carriers > 1 {
            compact::raw::write(&mut node).carriers -= 1;
        } else {
            log::raw::transfer::<false>(
                &mut node,
                &mut group,
                &mut self.queues,
                &mut self.retry_work,
            );
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Ledger>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Entry>() == 32);
    assert!(
        mem::size_of::<queue::Occupied<'static, 'static, Insert>>() == 4 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Option<queue::Occupied<'static, 'static, Insert>>>()
            == mem::size_of::<queue::Occupied<'static, 'static, Insert>>()
    );
};
