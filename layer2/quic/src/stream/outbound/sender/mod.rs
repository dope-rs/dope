use std::mem;

use crate::{stream::send, wire::varint};
pub(crate) use plans::Written;

mod plans;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Range {
    encoded_offset: u64,
    end: varint::VarInt,
}

impl Range {
    const FIN: u64 = 1 << 63;

    pub(crate) const fn new(prefix: varint::Span, boundary: send::Boundary) -> Self {
        let mark = match boundary {
            send::Boundary::More => 0,
            send::Boundary::End => Self::FIN,
        };
        Self {
            encoded_offset: prefix.start().get() | mark,
            end: prefix.end(),
        }
    }

    pub(crate) const fn offset(self) -> u64 {
        self.encoded_offset & !Self::FIN
    }

    /// The immutable range retains the admitted stream extent.
    pub(crate) const fn end(self) -> u64 {
        self.end.get()
    }

    pub(crate) const fn end_offset(self) -> varint::VarInt {
        self.end
    }

    pub(crate) const fn len(self) -> u64 {
        self.end() - self.offset()
    }

    pub(crate) const fn len_usize(self) -> usize {
        self.len() as usize
    }

    pub(crate) const fn boundary(self) -> send::Boundary {
        if self.encoded_offset & Self::FIN == 0 {
            send::Boundary::More
        } else {
            send::Boundary::End
        }
    }
}

const _: () = assert!(mem::size_of::<Range>() == 2 * mem::size_of::<u64>());
const _: () = assert!(mem::size_of::<Written>() == 3 * mem::size_of::<usize>());
const _: () = assert!(usize::BITS <= u64::BITS);
