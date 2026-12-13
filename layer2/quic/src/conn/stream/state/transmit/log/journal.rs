use crate::conn::{
    self,
    life::options::capacity,
    stream::state::transmit::{
        self,
        log::{Group, GroupTag, NodeTag, Records, RetryLedger, Selected},
    },
};
use o3::depot::{
    arena::slab::key,
    capacity::{Count, Reason},
};
use std::{mem, num::NonZero};

pub(super) struct Ledger {
    pub(super) active: u16,
    limit: u16,
    work: RetryLedger,
}

pub(in crate::conn) struct Entry {
    pub(super) key: key::Handle<NodeTag>,
    pub(super) probe: Option<NonZero<u16>>,
}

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
        for &[_, _, low, high] in fresh {
            let added = u64::from(u16::from_le_bytes([low, high]));
            sent = sent.checked_add(added).ok_or(ReserveError::Credit {
                sent,
                additional: added,
            })?;
        }
    }
    if let Err(reason) = state.deliveries.try_grow(fresh.len()) {
        return Err(ReserveError::Capacity {
            reason,
            records: fresh.len(),
        });
    }
    Ok((state.map.pending() - bytes as usize, sent))
}

impl Ledger {
    pub(super) fn retry<const REMOVE: bool>(&mut self, group: &mut Group, wire_len: u16) {
        for ledger in [&mut self.work, &mut group.retry_work] {
            if REMOVE {
                ledger.remove(1, u32::from(wire_len));
            } else {
                ledger.frames += 1;
                ledger.wire_bytes += u32::from(wire_len);
                ledger.wire_ceiling = ledger.wire_ceiling.max(wire_len);
            }
        }
    }

    fn has_room(&self, count: usize) -> bool {
        usize::from(self.active)
            .checked_add(count)
            .is_some_and(|active| active <= usize::from(self.limit))
    }
}

/// Fixed-capacity owner for stream records whose bytes remain retained.
pub(in crate::conn) struct Journal {
    pub(super) records: Records,
    pub(super) ledger: Ledger,
}

impl Journal {
    pub(in crate::conn) fn new(capacity: capacity::Capacity<capacity::Stream>) -> Self {
        let limit = capacity.get();
        Self {
            records: Records::new(limit),
            ledger: Ledger {
                active: 0,
                limit,
                work: RetryLedger::default(),
            },
        }
    }

    fn reclaim<const WHOLE: bool>(&mut self) -> Result<(), Reason> {
        let mut pair = self.records.reclaim().ok_or(Reason::Full)?.first();
        if WHOLE {
            while let Some(next) = pair.discard_next() {
                pair = next;
            }
        } else {
            let _ = pair.discard_next();
        }
        Ok(())
    }

    fn try_grow(&mut self, upper: usize) -> Result<(), Reason> {
        if !self.has_room(upper) {
            return Err(Reason::Full);
        }
        while self.records.group_room() < upper {
            self.reclaim::<true>()?;
        }
        while self.records.node_room() < upper {
            self.reclaim::<false>()?;
        }
        self.records
            .try_grow(Count::new(upper as u32), conn::BATCH_FLOOR)
    }

    pub(in crate::conn) fn has_room(&self, needed: usize) -> bool {
        self.ledger.has_room(needed)
    }

    pub(in crate::conn) fn resident(&self) -> usize {
        self.records.resident()
    }

    pub(in crate::conn) fn has_retry(&self) -> bool {
        !self.ledger.work.is_empty()
    }

    pub(in crate::conn) fn has_floor(&self, bytes: usize, minimum: usize) -> bool {
        self.ledger.work.has_floor(bytes, minimum)
    }

    pub(in crate::conn) fn arm_probes(&mut self) {
        self.records.arm();
    }

    pub(in crate::conn) fn cancel(&mut self, key: key::Handle<GroupTag>) {
        if let Ok(mut group) = self.records.group(key) {
            if let Some(value) = group.get_mut() {
                self.ledger
                    .work
                    .remove(value.retry_work.frames, value.retry_work.wire_bytes);
                self.ledger.active -= value.active;
                value.active = 0;
            } else {
                self.ledger.active -= 1;
            }
            group.cancel();
        }
    }

    pub(in crate::conn) fn lose(&mut self, handle: key::Handle<NodeTag>) {
        if let Some(pending) = Selected::take(self, handle) {
            pending.lose();
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Ledger>() == mem::size_of::<u32>() + mem::size_of::<RetryLedger>());
    assert!(mem::size_of::<Entry>() == 2 * mem::size_of::<u64>());
    assert!(!mem::needs_drop::<Entry>());
};
