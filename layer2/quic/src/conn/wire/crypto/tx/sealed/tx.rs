use crate::conn::{
    self,
    life::options::capacity,
    wire::crypto::tx::{
        bytes, limit,
        stores::{
            self,
            table::{self, prepared::Selection},
        },
    },
};
use crate::wire::{frame, varint};
use o3::{alloc, base::num::bounded};
/// Coordinates outbound TLS bytes with their independent delivery journal.
/// Selected packets borrow the byte owner; ACK/loss mutate only after that
/// borrow ends, and no record can outlive its generation-checked identity.
pub(in crate::conn) struct Tx {
    pub(in crate::conn::wire) bytes: bytes::Store,
    pub(in crate::conn) deliveries: table::Set,
}

impl Tx {
    pub(in crate::conn) fn write<const PROBE: bool, W: frame::Writer>(
        &mut self,
        epoch: conn::Epoch,
        room: usize,
        out: &mut W,
    ) -> Option<Selection<'_>> {
        let chosen = Selection::select::<PROBE>(self, epoch, room)?;
        let record = chosen.record;
        let data = chosen.bytes.slice(epoch, record)?;
        let offset = varint::VarInt::from_bounded(bounded::U64::mask(record.offset()));
        let len = varint::VarInt::from_bounded(bounded::U64::mask(record.len() as u64));
        out.write([
            &[frame::TYPE_CRYPTO],
            offset.pack().as_ref(),
            len.pack().as_ref(),
            data,
        ]);
        Some(chosen)
    }

    pub(in crate::conn) fn try_new(
        limit: capacity::Capacity<capacity::Crypto>,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            bytes: bytes::Store::new(),
            deliveries: table::Set::try_new(limit)?,
        })
    }

    pub(in crate::conn) fn has_sendable(&self, epoch: conn::Epoch) -> bool {
        self.deliveries.ready(epoch).is_some() || self.bytes.has_unsent(epoch)
    }

    pub(in crate::conn) fn can_write(&self, epoch: conn::Epoch, room: usize) -> bool {
        let range = match self.deliveries.ready(epoch) {
            Some(range) => *range,
            None => {
                let Some(range) = self.bytes.peek_unsent(epoch) else {
                    return false;
                };
                range
            }
        };
        limit(room, range.offset()) != 0
    }

    pub(in crate::conn) fn acknowledge(&mut self, handle: stores::Key) {
        let Some(ack): Option<stores::Acknowledged> = self.deliveries.acknowledge(handle) else {
            return;
        };
        if ack.epoch != conn::Epoch::Initial
            && let Some(offset) = ack.reclaim
        {
            self.bytes.reclaim_to(ack.epoch, offset);
        }
    }

    pub(in crate::conn) fn discard(&mut self, epoch: conn::Epoch) {
        self.deliveries.clear(epoch);
        self.bytes.discard(epoch);
    }

    pub(in crate::conn) fn retry(&mut self) {
        self.deliveries.clear(conn::Epoch::Initial);
        self.bytes.retry(conn::Epoch::Initial);
    }
}

/// Compile-time proof that the ownership boundary adds no runtime layout.
const _: () = assert!(
    std::mem::size_of::<Tx>()
        == std::mem::size_of::<bytes::Store>() + std::mem::size_of::<table::Set>()
);
