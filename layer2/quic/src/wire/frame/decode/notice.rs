use crate::wire::{frame::decode, packet::cid, varint};

use crate::wire::frame::decode::cursor::Cursor;
use decode::error;

/// A nonempty bounded connection ID and its reset token.
#[derive(Clone, PartialEq, Eq)]
pub struct Notice<C> {
    id: C,
    token: [u8; 16],
}

impl<'wire> Notice<cid::Ref<'wire>> {
    pub(crate) fn decode(
        cursor: &mut Cursor<'wire>,
        sequence: varint::VarInt,
        prior: varint::VarInt,
    ) -> Result<(Self, decode::Retire), error::Fault> {
        let [width] = *cursor.array::<1>()?;
        let length = usize::from(width);
        if length == 0 {
            return Err(error::Fault::InvalidConnectionId {
                sequence_number: sequence.get(),
                retire_prior_to: prior.get(),
                length,
            });
        }
        let retire = decode::Retire::try_new(sequence, prior, length)?;
        let bytes = cursor.bytes(length, length + 16)?;
        let id = cid::Ref::new(bytes).map_err(|source| error::Fault::ConnectionIdLength {
            sequence_number: sequence.get(),
            retire_prior_to: prior.get(),
            source,
        })?;
        let token = *cursor.array::<16>()?;
        Ok((Self { id, token }, retire))
    }

    pub(crate) fn into_owned(self) -> Notice<cid::Id> {
        Notice {
            id: self.id.into_owned(),
            token: self.token,
        }
    }
}

impl<C> Notice<C> {
    pub fn id(&self) -> &C {
        &self.id
    }

    pub(crate) fn into_parts(self) -> (C, [u8; 16]) {
        (self.id, self.token)
    }
}
