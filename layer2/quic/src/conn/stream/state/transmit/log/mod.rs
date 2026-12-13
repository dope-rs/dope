use crate::{
    conn::{
        self,
        stream::state::transmit::{self, FRAME_FIN, FRAME_HEADER, FRAME_WHOLE, emit, queue},
    },
    proto::recovery::pmtud,
    stream::send::Boundary,
    wire::varint,
};
use o3::base::num::bounded;
use o3::buffer::write::consume;
use o3::buffer::{self, write};
use o3::depot::{
    arena::{linked, slab::key},
    array,
    map::keyed,
};
use std::{mem, num::NonZero};

pub(in crate::conn) mod journal;
mod selected;
use selected::Selected;

type Records = keyed::Grouped<Group, Node, GroupTag, NodeTag, queue::Handle>;
type Pair<'a> = keyed::Pair<'a, Group, Node, GroupTag, NodeTag, queue::Handle>;
type Track<'a, const PROBE: bool> =
    keyed::Track<'a, Group, Node, GroupTag, NodeTag, PROBE, queue::Handle>;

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

struct Node {
    end: varint::VarInt,
    bytes: u16,
    boundary: Boundary,
    wire_len: NonZero<u16>,
    carriers: u16,
}

impl Node {
    fn replay<L: buffer::raw::Length>(
        &self,
        owner: queue::Handle,
        map: &mut queue::Map<'_>,
        frames: &mut write::raw::Slice<'_, &mut L, L>,
    ) -> Result<(), consume::Error> {
        let offset = self.end.get() - u64::from(self.bytes);
        let start = varint::VarInt::from_bounded(bounded::U64::mask(offset));
        let (core, lanes) = map.sources();
        let sender = core.retained(owner.0).into_fields();
        emit::write::<true, _>(sender, lanes, start, self.bytes, self.boundary, frames)
    }
}

struct Group {
    owner: queue::Handle,
    active: u16,
    retry_work: RetryLedger,
}

impl From<queue::Handle> for Group {
    fn from(owner: queue::Handle) -> Self {
        Self {
            owner,
            active: 1,
            retry_work: RetryLedger::default(),
        }
    }
}

fn owner(parent: Result<&Group, queue::Handle>) -> queue::Handle {
    match parent {
        Ok(group) => group.owner,
        Err(single) => single,
    }
}

const _: () = assert!(std::mem::size_of::<RetryLedger>() == std::mem::size_of::<u64>());
const _: () = assert!(
    u16::MAX as u64 * pmtud::MAX_PMTU <= u32::MAX as u64,
    "every capacity-bounded retry record must fit the aggregate wire ledger"
);
const _: () = assert!(pmtud::MAX_PMTU <= u16::MAX as u64);
const _: () = assert!(Records::NODE_SIZE == 48);
const _: () = assert!(Records::GROUP_SIZE == 72);

pub(in crate::conn) mod acks;

pub(in crate::conn) fn commit_streams<const N: usize>(
    state: &mut transmit::State<'_>,
    entries: &mut array::Vec<journal::Entry, N>,
    fresh: &[[u8; 4]],
    pending: usize,
    sent: u64,
    streams: &mut linked::Push<'_, key::Handle<NodeTag>>,
) {
    if !fresh.is_empty() {
        state.map.data_mut().schedule.consumed = true;
    }
    for entry in entries.drain() {
        let handle = Selected::commit(&mut state.deliveries, entry);
        if streams.push(handle).is_err() {
            unreachable!("carrier")
        }
    }
    for &[window, flags, low, high] in fresh {
        let Some(&owner) = state.scratch_pending.get(usize::from(window)) else {
            unreachable!("window")
        };
        let mut slot = owner.project(&mut state.map).into_entry();
        let entry = slot.get_mut();
        let extent = entry.pending;
        let bytes = u16::from_le_bytes([low, high]);
        let whole = flags & FRAME_WHOLE != 0;
        let pending = if whole {
            varint::Span::empty(extent.end())
        } else {
            extent.suffix(bytes)
        };
        let fin = flags & FRAME_FIN != 0;
        let header = u16::from(flags & FRAME_HEADER);
        let node = Node {
            end: pending.start(),
            bytes,
            boundary: if fin { Boundary::End } else { Boundary::More },
            wire_len: NonZero::<u16>::MIN.saturating_add(bytes + (header - 1)),
            carriers: 1,
        };
        let journal::Journal { records, ledger } = &mut state.deliveries;
        let key = if let Some(id) = entry.delivery_group {
            let Ok(mut group) = records.group(id) else {
                unreachable!("group")
            };
            let Ok((key, body)) = group.push(node) else {
                unreachable!("node")
            };
            body.active += 1;
            key
        } else {
            let Ok((anchor, key)) = records.insert(owner, node) else {
                unreachable!("record")
            };
            entry.delivery_group = Some(anchor);
            key
        };
        ledger.active += 1;
        entry.pending = pending;
        if fin {
            entry.phase = queue::Phase::Sent;
        }
        if whole {
            slot.set_active(false);
        }
        if streams.push(key).is_err() {
            unreachable!("carrier")
        }
    }
    state.map.data_mut().pending = pending;
    state.peer.total_sent = sent;
}

pub(in crate::conn) fn fits(journal: &journal::Journal, room: usize) -> bool {
    if journal.has_floor(room, 1) {
        return true;
    }
    let mut next = journal.records.first::<false>();
    for left in (0..conn::RECOVERY_STREAM_LIMIT).rev() {
        let Some(scan) = next else { break };
        if usize::from(scan.node().wire_len.get()) <= room {
            return true;
        }
        if left == 0 {
            break;
        }
        next = scan.advance();
    }
    false
}

pub(super) fn retry<L: buffer::raw::Length, const N: usize>(
    state: &mut transmit::State<'_>,
    entries: &mut array::Vec<journal::Entry, N>,
    frames: &mut write::raw::Slice<'_, &mut L, L>,
    limit: usize,
) {
    if limit != 0 {
        replay(
            state.deliveries.records.first::<false>(),
            &mut state.map,
            entries,
            limit,
            frames.remaining(),
            frames,
        );
    }
}

pub(in crate::conn) fn probe<L: buffer::raw::Length, const N: usize>(
    state: &mut transmit::State<'_>,
    entries: &mut array::Vec<journal::Entry, N>,
    frames: &mut write::raw::Slice<'_, &mut L, L>,
    limit: usize,
) {
    replay(
        state.deliveries.records.probe(),
        &mut state.map,
        entries,
        N,
        limit.saturating_sub(frames.len()),
        frames,
    );
}

fn replay<const PROBE: bool, L: buffer::raw::Length, const N: usize>(
    mut next: Option<Track<'_, PROBE>>,
    map: &mut queue::Map<'_>,
    entries: &mut array::Vec<journal::Entry, N>,
    mut room: usize,
    mut free: usize,
    frames: &mut write::raw::Slice<'_, &mut L, L>,
) {
    let Some(mut vacant) = entries.vacancy() else {
        return;
    };
    let mut left = conn::RECOVERY_STREAM_LIMIT;
    while let Some(scan) = next {
        let node = scan.node();
        let probe = if PROBE {
            NonZero::<u16>::MIN.checked_add(node.carriers)
        } else {
            None
        };
        if !PROBE || probe.is_some() {
            let size = usize::from(node.wire_len.get());
            if size <= free {
                if node.replay(owner(scan.parent()), map, frames).is_err() {
                    return;
                }
                vacant.insert(journal::Entry {
                    key: scan.key(),
                    probe,
                });
                free -= size;
                if !PROBE {
                    room -= 1;
                    if room == 0 {
                        return;
                    }
                }
                let Some(slot) = entries.vacancy() else {
                    return;
                };
                vacant = slot;
            } else if PROBE {
                return;
            }
        }
        if !PROBE {
            left -= 1;
            if left == 0 {
                return;
            }
        }
        next = scan.advance();
    }
}

const _: () = {
    assert!(mem::size_of::<Track<'static, false>>() <= 48);
    assert!(
        mem::size_of::<Option<Track<'static, false>>>() == mem::size_of::<Track<'static, false>>()
    );
    assert!(mem::size_of::<Track<'static, true>>() == mem::size_of::<Track<'static, false>>());
};
