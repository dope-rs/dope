use crate::wire::frame::{self, decode::error::Fault};
use crate::wire::varint::VarInt;

mod sealed;

/// Inclusive absolute ACK interval yielded only by validated topology.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct Span {
    smallest: u64,
    largest: u64,
}

impl Span {
    pub(crate) const fn smallest(self) -> u64 {
        self.smallest
    }

    pub(crate) const fn largest(self) -> u64 {
        self.largest
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct Validated<'wire> {
    first: Span,
    pairs: &'wire [u8],
}

impl<'wire> Validated<'wire> {
    pub const fn largest(&self) -> u64 {
        self.first.largest
    }

    pub(crate) fn spans(&self) -> (Span, impl Iterator<Item = Span> + use<'wire>) {
        (self.first, sealed::spans(self))
    }
}

pub(in crate::wire::frame) fn validate<'wire>(
    source: &mut &'wire [u8],
    offset: usize,
    count: VarInt,
    largest: VarInt,
    range: VarInt,
) -> Result<Validated<'wire>, Fault> {
    let actual = count.get();
    let maximum = frame::MAX_ADDITIONAL_ACK_RANGES as u64;
    if actual > maximum {
        return Err(Fault::AckCount { actual, maximum });
    }
    let largest = largest.get();
    let range = range.get();
    let smallest = largest
        .checked_sub(range)
        .ok_or(Fault::AckFirst { largest, range })?;
    let pairs = sealed::read(source, offset, actual, smallest)?;
    Ok(Validated {
        first: Span { smallest, largest },
        pairs,
    })
}
