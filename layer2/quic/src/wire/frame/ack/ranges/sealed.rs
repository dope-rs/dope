use crate::wire::{
    frame::{
        ack::ranges::{Span, Validated},
        decode::error::Fault,
    },
    varint,
};
use std::iter;

pub(super) fn read<'wire>(
    source: &mut &'wire [u8],
    offset: usize,
    count: u64,
    mut smallest: u64,
) -> Result<&'wire [u8], Fault> {
    let input = *source;
    let mut rest = input;
    for _ in 0..count {
        let gap = number(&mut rest, input.len(), offset)?;
        let range = number(&mut rest, input.len(), offset)?;
        let largest = smallest.checked_sub(gap + 2).ok_or(Fault::AckGap {
            previous_smallest: smallest,
            gap,
        })?;
        smallest = largest
            .checked_sub(range)
            .ok_or(Fault::AckRange { largest, range })?;
    }
    // SAFETY: both decoders return suffixes of this immutable input.
    let pairs = unsafe { input.get_unchecked(..input.len() - rest.len()) };
    *source = rest;
    Ok(pairs)
}

pub(super) fn spans<'wire>(ranges: &Validated<'wire>) -> impl Iterator<Item = Span> + use<'wire> {
    let mut rest = ranges.pairs;
    let mut smallest = ranges.first.smallest;
    iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        // SAFETY: read retained the exact prefix of complete pairs. Each
        // advance consumes both integers from that same immutable loan.
        let (gap, range) = unsafe {
            let gap = varint::raw::replay(rest);
            (gap.value().get(), varint::raw::replay(gap.rest()))
        };
        rest = range.rest();
        let largest = smallest - (gap + 2);
        smallest = largest - range.value().get();
        Some(Span { smallest, largest })
    })
}

fn number(rest: &mut &[u8], len: usize, offset: usize) -> Result<u64, Fault> {
    let value = varint::Decoded::parse(rest).map_err(|source| Fault::VarInt {
        offset: offset.saturating_add(len - rest.len()),
        source: source.into(),
    })?;
    *rest = value.rest();
    Ok(value.value().get())
}
