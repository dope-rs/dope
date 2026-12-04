use std::num::NonZero;

use crate::stream::outbound::sender::Range;
use crate::{stream::send, wire::varint};

/// The original selection after its complete wire image was admitted.
pub(crate) struct Written {
    pub(crate) pending: varint::Span,
    pub(crate) wire_len: NonZero<u16>,
    pub(crate) bytes: u16,
    pub(crate) boundary: send::Boundary,
}

impl Written {
    /// The scheduler window and stream extent stay frozen until sealing ends.
    pub(crate) fn selection(&self, index: u8) -> [u8; 4] {
        let [low, high] = self.bytes.to_le_bytes();
        let head = (self.wire_len.get() - self.bytes) as u8;
        let whole = u8::from(self.pending.len() == 0) << 6;
        let fin = u8::from(matches!(self.boundary, send::Boundary::End)) << 7;
        [index, head | whole | fin, low, high]
    }

    pub(crate) fn selected_len([_, _, low, high]: [u8; 4]) -> u16 {
        u16::from_le_bytes([low, high])
    }

    pub(crate) fn restore(row: [u8; 4], original: varint::Span) -> Self {
        let bytes = Self::selected_len(row);
        let flags = row[1];
        let pending = if flags & 0x40 != 0 {
            varint::Span::empty(original.end())
        } else {
            original.split_prefix(u64::from(bytes)).1
        };
        let header = u16::from(flags & 0x3f);
        Self {
            pending,
            bytes,
            wire_len: NonZero::<u16>::MIN.saturating_add(bytes + (header - 1)),
            boundary: if flags & 0x80 != 0 {
                send::Boundary::End
            } else {
                send::Boundary::More
            },
        }
    }

    pub(crate) const fn len(&self) -> u16 {
        self.bytes
    }

    pub(crate) const fn wire_len(&self) -> NonZero<u16> {
        self.wire_len
    }

    pub(crate) const fn range(&self) -> Range {
        let mark = match self.boundary {
            send::Boundary::More => 0,
            send::Boundary::End => Range::FIN,
        };
        Range {
            encoded_offset: (self.pending.start().get() - self.bytes as u64) | mark,
            end: self.pending.start(),
        }
    }
}
