use std::num::NonZero;

use crate::stream::outbound::sender::Range;
use crate::{
    stream::{outbound::Finish, send},
    wire::varint,
};

/// The original selection after its complete wire image was admitted.
pub(crate) struct Written {
    pub(crate) pending: varint::Span,
    pub(crate) wire_len: NonZero<u16>,
    pub(crate) bytes: u16,
    pub(crate) boundary: send::Boundary,
}

#[derive(Clone, Copy)]
pub(crate) struct View {
    pub(crate) pending: varint::Span,
    pub(crate) finish: Finish,
}

impl View {
    pub(crate) const fn next_offset(self) -> varint::VarInt {
        self.pending.start()
    }

    pub(crate) const fn unsent_len(self) -> usize {
        self.pending.len() as usize
    }

    pub(crate) const fn has_pending(self) -> bool {
        self.pending.len() != 0 || matches!(self.finish, Finish::Marked)
    }

    pub(crate) const fn boundary(self, take: usize) -> send::Boundary {
        if take >= self.unsent_len() && matches!(self.finish, Finish::Marked) {
            send::Boundary::End
        } else {
            send::Boundary::More
        }
    }

    pub(crate) fn prepare(self, limit: usize) -> (Range, varint::Span) {
        let (prefix, pending) = self.pending.split_prefix(limit as u64);
        let boundary = self.boundary(prefix.len() as usize);
        let mark = match boundary {
            send::Boundary::More => 0,
            send::Boundary::End => Range::FIN,
        };
        (
            Range {
                encoded_offset: prefix.start().get() | mark,
                end: prefix.end(),
            },
            pending,
        )
    }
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
