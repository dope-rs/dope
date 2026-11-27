use crate::{
    conn::{
        machine::storage::{self, demand},
        output::delivery,
        stream::state::transmit::{log, queue},
    },
    proto::recovery::pmtud,
    stream::outbound,
};
use links::{
    storage::Scan,
    topology::{Active, Record},
};
use o3::depot;
use o3::depot::index::Access;
use o3::depot::queue::indexed::keyed;
use o3::depot::queue::links::Index;
use std::{mem, num};

pub(in crate::conn) mod journal;
mod links;
mod planes;
pub(in crate::conn) mod raw;

/// The inserted node and its group retain the same journal topology and accounting loans.
type Insertion<'a, G> = (
    &'a mut demand::Table<Node, NodeTag, { u32::MAX }>,
    (
        demand::Occupied<'a, Group, GroupTag, { u32::MAX }, G>,
        &'a mut journal::Queues,
        &'a mut journal::Ledger,
        &'a mut RetryLedger,
    ),
);

struct GroupNodes {
    all: keyed::Fifo<storage::Key<NodeTag>, planes::All>,
    retry: keyed::Fifo<storage::Key<NodeTag>, planes::Delivery>,
    inflight: keyed::Fifo<storage::Key<NodeTag>, planes::Delivery>,
}

/// Exact encoder-observed STREAM-frame work linked into retry topology.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
struct RetryLedger {
    wire_bytes: u32,
    frames: u16,
    /// Conservative maximum after removals. Additions are exact; retaining a
    /// removed maximum can only keep GSO disabled until the ledger empties.
    wire_ceiling: u16,
}

impl RetryLedger {
    fn is_empty(self) -> bool {
        self == Self::default()
    }

    /// Proves a conservative lower bound after every record is sendable.
    fn has_floor(self, bytes: usize, minimum: usize) -> bool {
        if self.is_empty() {
            return false;
        }
        if usize::from(self.wire_ceiling) > bytes {
            return false;
        }
        if minimum <= 1 {
            return true;
        }
        let prior = minimum - 1;
        self.wire_bytes as usize > bytes.saturating_mul(prior)
            || self.frames as usize > crate::conn::PACKET_STREAM_CAPACITY.saturating_mul(prior)
    }
}

pub(in crate::conn) enum GroupTag {}
pub(in crate::conn) enum NodeTag {}

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub(in crate::conn) struct GroupId(storage::Key<GroupTag>);

impl GroupId {
    fn new(key: storage::Key<GroupTag>) -> Self {
        Self(key)
    }

    fn key(self) -> storage::Key<GroupTag> {
        self.0
    }
}

/// Retry traversal capability tied to one packet-building turn.
/// Every candidate consumes one unit, including size or duplicate rejections,
/// and the capability cannot outlive its borrowed counter.
pub(super) enum Step {
    Taken,
    Empty,
}

pub(in crate::conn) struct RetryWork<'turn> {
    remaining: &'turn mut usize,
    cursor: Cursor,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Position {
    group: storage::Key<GroupTag>,
    node: storage::Key<NodeTag>,
}

enum Cursor {
    Start,
    At(Position),
    End,
}

impl<'turn> RetryWork<'turn> {
    pub(in crate::conn) fn new(left: &'turn mut usize) -> Self {
        Self {
            remaining: left,
            cursor: Cursor::Start,
        }
    }

    fn take(&mut self) -> Step {
        let Some(next) = self.remaining.checked_sub(1) else {
            return Step::Empty;
        };
        *self.remaining = next;
        Step::Taken
    }
}

pub(in crate::conn) struct ProbeWork {
    cursor: Option<Position>,
}

const _: () = {
    assert!(std::mem::size_of::<Option<Position>>() == 16);
    assert!(std::mem::size_of::<ProbeWork>() == 16);
    assert!(std::mem::size_of::<RetryWork<'static>>() == 32);
};

struct Node {
    group: GroupId,
    range: outbound::Range,
    wire_len: num::NonZero<u16>,
    carriers: u16,
    all: keyed::Link<storage::Key<NodeTag>, planes::All>,
    delivery: keyed::Link<storage::Key<NodeTag>, planes::Delivery>,
}

impl From<(Index, (GroupId, &outbound::Written))> for Node {
    fn from((index, (group, written)): (Index, (GroupId, &outbound::Written))) -> Self {
        Self {
            group,
            range: written.range(),
            wire_len: written.wire_len(),
            carriers: 1,
            all: keyed::Link::from(index),
            delivery: keyed::Link::from(index),
        }
    }
}

impl Node {
    /// An acknowledged node remains in its stream-order list until every
    /// preceding node is acknowledged. Its existing link state is the tag, so
    /// retaining an ACK hole costs no extra storage in the fixed node pool.
    fn is_acked(&self, key: storage::Key<NodeTag>) -> bool {
        self.carriers == 0 && !self.delivery.is_linked(key)
    }
}

struct Group {
    owner: queue::Handle,
    active: bool,
    retry_work: RetryLedger,
    /// Capacity-bounded resident count preserving the group slot layout.
    len: u16,
    nodes: GroupNodes,
    retry: keyed::Link<storage::Key<GroupTag>, planes::Retry>,
    reclaim: keyed::Link<storage::Key<GroupTag>, planes::Reclaim>,
    probe: keyed::Link<storage::Key<GroupTag>, planes::Probe>,
}

impl From<(Index, queue::Handle)> for Group {
    fn from((index, owner): (Index, queue::Handle)) -> Self {
        Self {
            owner,
            active: true,
            retry_work: RetryLedger::default(),
            len: 0,
            nodes: GroupNodes {
                all: keyed::Fifo::new(),
                retry: keyed::Fifo::new(),
                inflight: keyed::Fifo::new(),
            },
            retry: keyed::Link::from(index),
            reclaim: keyed::Link::from(index),
            probe: keyed::Link::from(index),
        }
    }
}

const _: () = assert!(std::mem::size_of::<RetryLedger>() == std::mem::size_of::<u64>());
const _: () = assert!(
    u16::MAX as u64 * pmtud::MAX_PMTU <= u32::MAX as u64,
    "every capacity-bounded retry record must fit the aggregate wire ledger"
);
const _: () = assert!(std::mem::size_of::<Node>() == 48);
const _: () = assert!(std::mem::size_of::<Option<Node>>() == 48);
const _: () = assert!(std::mem::size_of::<Option<Group>>() == 72);
const _: () = assert!(std::mem::size_of::<demand::Table<Node, NodeTag, { u32::MAX }>>() == 32);
const _: () = assert!(std::mem::size_of::<demand::Table<Group, GroupTag, { u32::MAX }>>() == 32);

mod acks;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(in crate::conn) struct Retry(storage::Key<log::NodeTag>);

// SAFETY: retry traversal selects only members of the active retry groups.
unsafe impl log::raw::Selected for Retry {
    fn key(self) -> delivery::StreamKey {
        self.0
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::conn) struct Probe {
    key: storage::Key<log::NodeTag>,
    carriers: num::NonZero<u16>,
}

// SAFETY: probe traversal selects only carriers in the active probe groups.
unsafe impl log::raw::Selected for Probe {
    fn key(self) -> delivery::StreamKey {
        self.key
    }
}

impl<'d> super::State<'d> {
    pub(in crate::conn) unsafe fn retry<W: crate::conn::output::control::encode::Transaction>(
        &mut self,
        work: &mut RetryWork<'_>,
        selected: &[journal::Entry],
        frames: &mut W,
        limit: usize,
    ) -> Result<Option<Retry>, W::ExactError> {
        let room = limit.saturating_sub(frames.as_ref().len());
        loop {
            let retired = 'scan: {
                let mut next = match work.cursor {
                    Cursor::Start => Scan::<planes::Retry>::first(&self.deliveries),
                    Cursor::At(position) => Scan::<planes::Retry>::bind(&self.deliveries, position),
                    Cursor::End => None,
                };
                while let Step::Taken = work.take() {
                    let Some(scan) = next else { return Ok(None) };
                    let (position, group, node) = scan.get();
                    next = scan.next();
                    work.cursor = match &next {
                        Some(scan) => Cursor::At(scan.get().0),
                        None => Cursor::End,
                    };
                    let retry = Retry(position.node);
                    if usize::from(node.wire_len.get()) > room
                        || selected.iter().any(
                            |item| matches!(item, journal::Entry::Retry(seen) if *seen == retry),
                        )
                    {
                        continue;
                    }
                    let Some(mut sender) = self.map.occupied(group.owner) else {
                        break 'scan retry;
                    };
                    let id = sender.id();
                    let (_, entry, chunks, _, _, _) = sender.split();
                    let mut cursor = queue::Cursor::default();
                    let source = super::Prepared {
                        cursor: &mut cursor,
                        chunks: chunks.into(),
                        range: node.range,
                        start: entry.base_offset.get() - entry.front as u64,
                    };
                    // SAFETY: this active node and original owner generation
                    // retain the initialized range; wire_len fits the same suffix.
                    unsafe { source.write(id, frames)? };
                    return Ok(Some(retry));
                }
                return Ok(None);
            };
            Candidate {
                journal: &mut self.deliveries,
                selected: retired,
            }
            .record()
            .0
            .cancel();
            work.cursor = Cursor::Start;
        }
    }

    pub(in crate::conn) unsafe fn probe<W: crate::conn::output::control::encode::Transaction>(
        &mut self,
        work: &mut ProbeWork,
        selected: &[journal::Entry],
        frames: &mut W,
        limit: usize,
    ) -> Result<Option<Probe>, W::ExactError> {
        loop {
            let retired = 'scan: {
                let Some(cursor) = work.cursor else {
                    return Ok(None);
                };
                let mut next = Scan::<planes::Probe>::bind(&self.deliveries, cursor);
                while let Some(scan) = next {
                    let (position, group, node) = scan.get();
                    next = scan.next();
                    work.cursor = next.as_ref().map(|scan| scan.get().0);
                    let Some(carriers) = node.carriers.checked_add(1).and_then(num::NonZero::new)
                    else {
                        continue;
                    };
                    let probe = Probe {
                        key: position.node,
                        carriers,
                    };
                    if selected
                        .iter()
                        .any(|item| matches!(item, journal::Entry::Probe(seen) if *seen == probe))
                    {
                        continue;
                    }
                    if usize::from(node.wire_len.get())
                        > limit.saturating_sub(frames.as_ref().len())
                    {
                        return Ok(None);
                    }
                    let Some(mut sender) = self.map.occupied(group.owner) else {
                        break 'scan probe;
                    };
                    let id = sender.id();
                    let (_, entry, chunks, _, _, _) = sender.split();
                    let mut cursor = queue::Cursor::default();
                    let source = super::Prepared {
                        cursor: &mut cursor,
                        chunks: chunks.into(),
                        range: node.range,
                        start: entry.base_offset.get() - entry.front as u64,
                    };
                    // SAFETY: this active node and original owner generation
                    // retain the initialized range; wire_len fits the same suffix.
                    unsafe { source.write(id, frames)? };
                    return Ok(Some(probe));
                }
                return Ok(None);
            };
            Candidate {
                journal: &mut self.deliveries,
                selected: retired,
            }
            .record()
            .0
            .cancel();
            work.cursor = self.deliveries.queues.probe.cursor;
        }
    }
}

struct Candidate<'a, P> {
    journal: &'a mut journal::Journal,
    selected: P,
}

// SAFETY: traversal or the frozen packet selection retains the node and its
// active group in this journal until the selected operation consumes them.
unsafe impl<P: raw::Selected> depot::raw::Source<P> for Candidate<'_, P> {
    type Key = delivery::StreamKey;

    fn key(&self) -> Self::Key {
        self.selected.key()
    }
}

impl<'a, P: raw::Selected> Candidate<'a, P> {
    fn record(self) -> (Record<'a, P, (), Active>, P) {
        let live = Access::into_live(self);
        let live = unsafe { live.map(|(owner, key)| ((owner.journal, owner.selected), key)) };
        Record::project(live)
    }
}

impl Candidate<'_, Retry> {
    fn commit(self) -> delivery::StreamKey {
        let (record, retry) = self.record();
        record.resend();
        retry.0
    }
}

impl Candidate<'_, Probe> {
    fn commit(self) -> delivery::StreamKey {
        let (record, probe) = self.record();
        record.probe(probe.carriers);
        probe.key
    }
}

const _: () = {
    assert!(mem::size_of::<Retry>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Probe>() == 2 * mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Retry>>() == mem::size_of::<Retry>());
    assert!(mem::size_of::<Option<Probe>>() == mem::size_of::<Probe>());
    assert!(!mem::needs_drop::<Retry>());
    assert!(!mem::needs_drop::<Probe>());
    assert!(mem::size_of::<Candidate<'static, Retry>>() == 16);
    assert!(mem::size_of::<Candidate<'static, Probe>>() == 24);
};
