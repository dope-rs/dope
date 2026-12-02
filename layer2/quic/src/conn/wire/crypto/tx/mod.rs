use o3::{alloc, base::num::bounded};

use crate::conn;
use crate::conn::machine::storage::capacity;
use crate::conn::output::delivery;
use crate::wire::{frame, varint};

pub(in crate::conn::wire) mod bytes;
mod commit;
mod queues;
mod stores;
use bytes::Crypto;
use commit::Commit;
pub(in crate::conn::wire::crypto::tx) use queues::{Flights, Ready};
pub(in crate::conn) use stores::{Key, table::Prepared};

/// Encoded CRYPTO selection retaining its unchanged transmission owner.
pub(in crate::conn) struct Selection<'tx> {
    tx: &'tx mut Tx,
    commit: Commit,
}

/// Coordinates outbound TLS bytes with their independent delivery journal.
/// Selected packets borrow the byte owner; ACK/loss mutate only after that
/// borrow ends, and no record can outlive its generation-checked identity.
pub(in crate::conn) struct Tx {
    pub(in crate::conn::wire) bytes: bytes::Store,
    deliveries: stores::Set,
}

fn limit(room: usize, offset: u64) -> usize {
    let fixed = 1 + varint::VarInt::width(offset as usize);
    let mut data = room.saturating_sub(fixed + 1);
    loop {
        let next = room.saturating_sub(fixed + varint::VarInt::width(data));
        if next >= data {
            return data;
        }
        data = next;
    }
}

impl Tx {
    pub(in crate::conn) fn try_new(
        limit: capacity::Capacity<capacity::Crypto>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            bytes: bytes::Store::new(),
            deliveries: stores::Set::try_new(limit)?,
        })
    }

    pub(in crate::conn) fn has_sendable(&self, epoch: conn::Epoch) -> bool {
        self.deliveries.has_ready(epoch) || self.bytes.has_unsent(epoch)
    }

    fn select<const PROBE: bool>(&self, epoch: conn::Epoch, room: usize) -> Option<Commit> {
        if PROBE {
            let commit = self.deliveries.probe(epoch)?;
            let record = commit.record();
            if record.len() > limit(room, record.offset()) {
                return None;
            }
            return Some(commit);
        }
        let ready = self.deliveries.ready(epoch);
        let range = match ready {
            Some((_, range)) => Some(range),
            None => self.bytes.peek_unsent(epoch),
        }?;
        let (record, rest) = range.split(limit(room, range.offset()))?;
        Some(Commit(match ready {
            Some((key, _)) => commit::State::Ready { key, record, rest },
            None => commit::State::Fresh { epoch, record },
        }))
    }

    pub(in crate::conn) fn can_write(&self, epoch: conn::Epoch, room: usize) -> bool {
        self.select::<false>(epoch, room).is_some()
    }

    pub(in crate::conn) unsafe fn write<const PROBE: bool, W: frame::raw::Writer<true>>(
        &mut self,
        epoch: conn::Epoch,
        room: usize,
        out: &mut W,
    ) -> Result<Option<Selection<'_>>, W::ExactError> {
        let Some(commit) = self.select::<PROBE>(epoch, room) else {
            return Ok(None);
        };
        let record = commit.record();
        let Some(data) = self.bytes.slice(epoch, record) else {
            return Ok(None);
        };
        let offset = varint::VarInt::from_bounded(bounded::U64::mask(record.offset()));
        let len = varint::VarInt::from_bounded(bounded::U64::mask(record.len() as u64));
        // SAFETY: the selection admitted header plus this unchanged original Tx slice.
        unsafe { frame::write_crypto::<true, _>(out, offset, len, data) }?;
        Ok(Some(Selection { tx: self, commit }))
    }

    pub(in crate::conn) fn acknowledge(&mut self, handle: delivery::CryptoKey) {
        let Some(ack): Option<stores::Acknowledged> = self.deliveries.acknowledge(handle) else {
            return;
        };
        if ack.epoch != conn::Epoch::Initial
            && let Some(offset) = ack.reclaim
        {
            self.bytes.reclaim_to(ack.epoch, offset);
        }
    }

    pub(in crate::conn) fn arm_probes(&mut self, epoch: conn::Epoch) {
        self.deliveries.arm_probes(epoch)
    }

    pub(in crate::conn) fn discard(&mut self, epoch: conn::Epoch) {
        self.deliveries.clear(epoch);
        self.bytes.discard(epoch);
    }

    pub(in crate::conn) fn retry(&mut self) {
        self.deliveries.clear(conn::Epoch::Initial);
        self.bytes.retry(conn::Epoch::Initial);
    }

    pub(in crate::conn) fn bytes(&self, epoch: conn::Epoch) -> &[u8] {
        self.bytes.bytes(epoch)
    }
}

/// Compile-time proof that the ownership boundary adds no runtime layout.
const _: () = assert!(
    std::mem::size_of::<Tx>()
        == std::mem::size_of::<bytes::Store>() + std::mem::size_of::<stores::Set>()
);
