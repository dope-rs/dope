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
