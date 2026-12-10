use crate::{
    conn::stream::state::transmit::{log, queue},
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
pub(in crate::conn) struct RetryWork<'turn> {
    remaining: &'turn mut usize,
    cursor: Cursor,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Position {
    group: key::Handle<GroupTag>,
    node: key::Handle<NodeTag>,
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

impl
    From<(
        Index,
        (key::Handle<GroupTag>, outbound::Range, num::NonZero<u16>),
    )> for Node
{
    fn from(
        (index, (group, range, wire_len)): (
            Index,
            (key::Handle<GroupTag>, outbound::Range, num::NonZero<u16>),
        ),
    ) -> Self {
        Self {
            group,
            range,
            wire_len,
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

const _: () = {
    assert!(mem::size_of::<Retry>() == mem::size_of::<u64>());
    assert!(mem::size_of::<Probe>() == 2 * mem::size_of::<u64>());
    assert!(mem::size_of::<Option<Retry>>() == mem::size_of::<Retry>());
    assert!(mem::size_of::<Option<Probe>>() == mem::size_of::<Probe>());
    assert!(!mem::needs_drop::<Retry>());
    assert!(!mem::needs_drop::<Probe>());
};
