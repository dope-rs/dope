use crate::conn::stream::state::transmit::log::NodeTag;
use crate::conn::stream::state::transmit::{self, queue};
use crate::conn::{
    life::options::capacity, machine::storage::compact, stream::state::transmit::log,
};
use crate::stream::outbound;
use o3::depot::arena::slab::key;
use o3::depot::{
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
    pub(super) ledger: Ledger,
    pub(super) work: log::RetryLedger,
}

pub(super) struct Ledger {
    pub(super) active: u16,
    pub(super) limit: u16,
}

pub(in crate::conn) enum Entry {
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
    fresh: &[[u8; 4]],
    bytes: u64,
) -> Result<(usize, u64), ReserveError> {
    let mut sent = state.peer.total_sent();
    if let Some(next) = sent.checked_add(bytes) {
        sent = next;
    } else {
        for &row in fresh {
            let added = u64::from(outbound::Written::selected_len(row));
            sent = sent.checked_add(added).ok_or(ReserveError::Credit {
                sent,
                additional: added,
            })?;
        }
    }
    if let Err(reason) = log::raw::try_grow(&mut state.deliveries, fresh.len()) {
        return Err(ReserveError::Capacity {
            reason,
            records: fresh.len(),
        });
    }
    Ok((state.map.pending() - bytes as usize, sent))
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
}

impl Journal {
    pub(in crate::conn) fn new(capacity: capacity::Capacity<capacity::Stream>) -> Self {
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
                ledger: Ledger::new(capacity),
                work: log::RetryLedger::default(),
            },
        }
    }

    pub(in crate::conn) fn has_room(&self, needed: usize) -> bool {
        self.queues.ledger.has_room(needed)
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
        !self.queues.work.is_empty()
    }

    pub(in crate::conn) fn has_floor(&self, bytes: usize, minimum: usize) -> bool {
        self.queues.work.has_floor(bytes, minimum)
    }

    pub(in crate::conn) fn arm_probes(&mut self) {
        self.queues.probe.cursor = log::raw::Scan::<true>::first(self)
            .as_ref()
            .map(log::raw::Scan::position);
    }

    pub(in crate::conn) fn probe_work(&self) -> log::ProbeWork {
        log::ProbeWork {
            cursor: self.queues.probe.cursor,
        }
    }

    pub(in crate::conn) fn cancel(&mut self, key: key::Handle<log::GroupTag>) {
        if let Some(group) = log::raw::active_group(&mut self.groups, key) {
            log::raw::cancel(group, &self.nodes, &mut self.queues);
        }
    }

    pub(in crate::conn) fn lose(&mut self, handle: key::Handle<NodeTag>) {
        if let Some(pending) = log::raw::Pending::take(self, handle) {
            pending.lose();
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Ledger>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Entry>() <= 3 * mem::size_of::<u64>());
    assert!(
        mem::size_of::<queue::Occupied<'static, 'static, Insert>>() == 4 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Option<queue::Occupied<'static, 'static, Insert>>>()
            == mem::size_of::<queue::Occupied<'static, 'static, Insert>>()
    );
};
