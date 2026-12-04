use crate::conn::output::control::encode::Transaction;
use crate::{
    conn::stream::state::transmit::{self, log, queue},
    proto::recovery::pmtud,
    stream::outbound,
};
use o3::depot::arena::slab::key;
use o3::depot::queue::links::{self, Hook, Index};
use std::{mem, num};

pub(in crate::conn) mod journal;
pub(in crate::conn) mod raw;

struct GroupNodes {
    all: links::raw::Chain,
    retry: links::raw::Chain,
    inflight: links::raw::Chain,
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
    fn remove(&mut self, frames: u16, bytes: u32) {
        self.frames -= frames;
        self.wire_bytes -= bytes;
        if self.frames == 0 {
            self.wire_ceiling = 0;
        }
    }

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
            || self.frames as usize > crate::conn::RECOVERY_STREAM_LIMIT.saturating_mul(prior)
    }
}

pub(in crate::conn) enum GroupTag {}
pub(in crate::conn) enum NodeTag {}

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
    group: key::Handle<GroupTag>,
    node: key::Handle<NodeTag>,
}

struct Scan<'a, const PROBE: bool> {
    journal: &'a journal::Journal,
    group: links::Index,
    node: links::Index,
}

impl<'a, const PROBE: bool> Scan<'a, PROBE> {
    fn first(journal: &'a journal::Journal) -> Option<Self> {
        let group = (if PROBE {
            &journal.queues.probe.chain
        } else {
            &journal.queues.retry
        })
        .first()?;
        Some(unsafe { Self::head(journal, group) })
    }

    fn bind(journal: &'a journal::Journal, position: Position) -> Option<Self> {
        let group = journal
            .groups
            .get(position.group.index(), position.group.generation())?;
        let group_at = raw::index(position.group);
        if !(if PROBE { &group.probe } else { &group.retry }).is_linked(group_at.get()) {
            return None;
        }
        let node = journal
            .nodes
            .get(position.node.index(), position.node.generation())?;
        let node_at = raw::index(position.node);
        if !node.delivery.is_linked(node_at.get()) || node.group != position.group {
            return None;
        }
        Some(Self {
            journal,
            group: group_at,
            node: node_at,
        })
    }

    unsafe fn head(journal: &'a journal::Journal, group: links::Index) -> Self {
        let state = unsafe { raw::group_ref(&journal.groups, group) }.1;
        let node = unsafe {
            (if PROBE {
                &state.nodes.inflight
            } else {
                &state.nodes.retry
            })
            .front_key()
        };
        Self {
            journal,
            group,
            node,
        }
    }

    fn get(&self) -> (Position, &'a Group, &'a Node) {
        let (group, parent) = unsafe { raw::group_ref(&self.journal.groups, self.group) };
        let (node, value) = unsafe { raw::node_ref(&self.journal.nodes, self.node) };
        (Position { group, node }, parent, value)
    }

    fn next(mut self) -> Option<Self> {
        let (_, group, node) = self.get();
        if let Some(next) = node.delivery.next_index() {
            self.node = next;
            Some(self)
        } else {
            let group = (if PROBE { &group.probe } else { &group.retry }).next_index()?;
            Some(unsafe { Self::head(self.journal, group) })
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Scan<'static, false>>() <= 48);
    assert!(
        std::mem::size_of::<Option<Scan<'static, false>>>()
            == std::mem::size_of::<Scan<'static, false>>()
    );
    assert!(
        std::mem::size_of::<Scan<'static, true>>() == std::mem::size_of::<Scan<'static, false>>()
    );
};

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
    group: key::Handle<GroupTag>,
    range: outbound::Range,
    wire_len: num::NonZero<u16>,
    carriers: u16,
    all: Hook,
    delivery: Hook,
}

impl From<(Index, (key::Handle<GroupTag>, &outbound::Written))> for Node {
    fn from(
        (index, (group, written)): (Index, (key::Handle<GroupTag>, &outbound::Written)),
    ) -> Self {
        Self {
            group,
            range: written.range(),
            wire_len: written.wire_len(),
            carriers: 1,
            all: Hook::new(index),
            delivery: Hook::new(index),
        }
    }
}

impl Node {
    /// An acknowledged node remains in its stream-order list until every
    /// preceding node is acknowledged. Its existing link state is the tag, so
    /// retaining an ACK hole costs no extra storage in the fixed node pool.
    fn is_acked(&self, key: key::Handle<NodeTag>) -> bool {
        self.carriers == 0 && !self.delivery.is_linked(key.index() as usize)
    }

    fn hook<const PLANE: usize>(&self) -> &Hook {
        const { assert!(PLANE < 2) };
        if PLANE == 0 {
            &self.all
        } else {
            &self.delivery
        }
    }
}

struct Group {
    owner: queue::Handle,
    active: bool,
    retry_work: RetryLedger,
    /// Capacity-bounded resident count preserving the group slot layout.
    len: u16,
    nodes: GroupNodes,
    retry: Hook,
    reclaim: Hook,
    probe: Hook,
}

impl From<(Index, queue::Handle)> for Group {
    fn from((index, owner): (Index, queue::Handle)) -> Self {
        Self {
            owner,
            active: true,
            retry_work: RetryLedger::default(),
            len: 0,
            nodes: GroupNodes {
                all: links::raw::Chain::new(),
                retry: links::raw::Chain::new(),
                inflight: links::raw::Chain::new(),
            },
            retry: Hook::new(index),
            reclaim: Hook::new(index),
            probe: Hook::new(index),
        }
    }
}

impl Group {
    fn hook<const PLANE: usize>(&self) -> &Hook {
        const { assert!(PLANE < 3) };
        match PLANE {
            0 => &self.retry,
            1 => &self.probe,
            _ => &self.reclaim,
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

pub(in crate::conn) mod acks;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(in crate::conn) struct Retry(key::Handle<log::NodeTag>);

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::conn) struct Probe {
    key: key::Handle<log::NodeTag>,
    carriers: num::NonZero<u16>,
}

/// # Safety
/// Selected rows and original stream owners remain retained through packet admission.
pub(in crate::conn) unsafe fn retry<'d, W: Transaction>(
    state: &mut transmit::State<'d>,
    work: &mut RetryWork<'_>,
    selected: &[journal::Entry],
    frames: &mut W,
    limit: usize,
) -> Result<Option<Retry>, W::ExactError> {
    let room = limit.saturating_sub(frames.as_ref().len());
    loop {
        let retired = 'scan: {
            let mut next = match work.cursor {
                Cursor::Start => Scan::<false>::first(&state.deliveries),
                Cursor::At(position) => Scan::<false>::bind(&state.deliveries, position),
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
                    || selected
                        .iter()
                        .any(|item| matches!(item, journal::Entry::Retry(seen) if *seen == retry))
                {
                    continue;
                }
                let Some(mut sender) = state.map.occupied(group.owner) else {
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
        unsafe { raw::cancel_selected(&mut state.deliveries, retired.0) };
        work.cursor = Cursor::Start;
    }
}

/// # Safety
/// Selected rows and original stream owners remain retained through packet admission.
pub(in crate::conn) unsafe fn probe<'d, W: Transaction>(
    state: &mut transmit::State<'d>,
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
            let mut next = Scan::<true>::bind(&state.deliveries, cursor);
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
                if usize::from(node.wire_len.get()) > limit.saturating_sub(frames.as_ref().len()) {
                    return Ok(None);
                }
                let Some(mut sender) = state.map.occupied(group.owner) else {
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
        unsafe { raw::cancel_selected(&mut state.deliveries, retired.key) };
        work.cursor = state.deliveries.queues.probe.cursor;
    }
}

const _: () = {
    assert!(mem::size_of::<Retry>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Probe>() == 2 * mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Retry>>() == mem::size_of::<Retry>());
    assert!(mem::size_of::<Option<Probe>>() == mem::size_of::<Probe>());
    assert!(!mem::needs_drop::<Retry>());
    assert!(!mem::needs_drop::<Probe>());
};
