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
    let pairs = &input[..input.len() - rest.len()];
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
        let gap = replay(&mut rest);
        let range = replay(&mut rest);
        let largest = smallest - (gap + 2);
        smallest = largest - range;
        Some(Span { smallest, largest })
    })
}

fn replay(rest: &mut &[u8]) -> u64 {
    let Ok(value) = varint::VarInt::take(rest) else {
        unreachable!("ack")
    };
    value.get()
}

fn number(rest: &mut &[u8], len: usize, offset: usize) -> Result<u64, Fault> {
    let value = varint::Decoded::parse(rest).map_err(|source| Fault::VarInt {
        offset: offset.saturating_add(len - rest.len()),
        source: source.into(),
    })?;
    *rest = value.rest();
    Ok(value.value().get())
}
