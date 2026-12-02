use o3::buffer::write::consume;

use crate::wire::varint;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    Underflow {
        offset: usize,
        actual: usize,
        required: usize,
    },
    VarInt {
        offset: usize,
        source: varint::Error,
    },
    BadType {
        value: u8,
    },
    AckCount {
        actual: u64,
        maximum: u64,
    },
    AckFirst {
        largest: u64,
        range: u64,
    },
    AckGap {
        previous_smallest: u64,
        gap: u64,
    },
    AckRange {
        largest: u64,
        range: u64,
    },
    InvalidConnectionId {
        sequence_number: u64,
        retire_prior_to: u64,
        length: usize,
    },
    ConnectionIdLength {
        sequence_number: u64,
        retire_prior_to: u64,
        source: consume::Error,
    },
    InvalidToken {
        length: usize,
    },
    InvalidLength {
        offset: u64,
        length: u64,
    },
    InvalidStreamCount {
        value: u64,
    },
}

impl Fault {
    pub fn check_span(offset: varint::VarInt, len: varint::VarInt) -> Result<(), Self> {
        if offset.get() + len.get() > varint::VarInt::MAX {
            return Err(Self::InvalidLength {
                offset: offset.get(),
                length: len.get(),
            });
        }
        Ok(())
    }
}
