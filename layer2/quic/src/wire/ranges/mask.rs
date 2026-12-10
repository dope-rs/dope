use crate::wire::ranges::inserts::Part;
use crate::{proto::recovery::pmtud, wire::varint::VarInt};
use o3::alloc::{self, BoxArrayExt as _};
use std::ops::Range;

const BITS: usize = u32::BITS as usize;
const WORDS: usize = (u16::MAX as usize + 1) / BITS;

/// Disjoint wire payloads own their byte positions. Sparse cuts fit in whole
/// words within a frame; densely fragmented frames use one bit per position.
pub(crate) struct Mask(Box<[u32; WORDS]>);

impl Mask {
    pub(crate) fn try_new() -> Result<Self, alloc::Exhausted> {
        Ok(Self(Box::try_repeat(0)?))
    }

    pub(super) fn record<'a>(
        &mut self,
        wire: Range<usize>,
        span: Range<usize>,
        pairs: impl ExactSizeIterator<Item = &'a [Part; 2]>,
    ) {
        if let Some(word) = packed(&wire, pairs.len()) {
            for (slot, pair) in self.0[word..].iter_mut().zip(pairs) {
                *slot = ((pair[0].range().end as u32) << 16) | pair[1].range().start as u32;
            }
            return;
        }
        let base = wire.start;
        let low = base + span.start;
        let high = base + span.end;
        let (a, b) = (low / BITS, high / BITS);
        let left = u32::MAX << (low % BITS);
        let right = u32::MAX >> (BITS - 1 - high % BITS);
        if a == b {
            self.0[a] &= !(left & right);
        } else {
            self.0[a] &= !left;
            self.0[a + 1..b].fill(0);
            self.0[b] &= !right;
        }
        for pair in pairs {
            for at in [base + pair[0].range().end, base + pair[1].range().start] {
                self.0[at / BITS] |= 1 << (at % BITS);
            }
        }
    }

    fn next(&self, start: usize) -> usize {
        let word = start / BITS;
        let first = self.0[word] & (u32::MAX << (start % BITS));
        if first != 0 {
            return word * BITS + first.trailing_zeros() as usize;
        }
        for (index, &value) in self.0[word + 1..].iter().enumerate() {
            if value != 0 {
                return (word + index + 1) * BITS + value.trailing_zeros() as usize;
            }
        }
        unreachable!("boundary")
    }

    pub(super) fn parts(
        &self,
        offset: VarInt,
        wire: Range<usize>,
        from: u16,
        bytes: u16,
        count: u16,
    ) -> impl ExactSizeIterator<Item = Part> + '_ {
        let word = (count > 1)
            .then(|| packed(&wire, usize::from(count) - 1))
            .flatten();
        let wire = wire.start;
        let mut first = usize::from(from);
        let mut compact = 0;
        (0..count).map(move |index| {
            let start = first;
            let end = if index + 1 == count {
                start + usize::from(bytes) - compact
            } else if let Some(word) = word {
                let pair = self.0[word + usize::from(index)];
                first = usize::from(pair as u16);
                (pair >> 16) as usize
            } else {
                let end = self.next(wire + start + 1);
                first = self.next(end + 1) - wire;
                end - wire
            };
            let base = offset.get();
            let part = Part::new(base, base + start as u64..base + end as u64, compact as u32);
            compact += end - start;
            part
        })
    }
}

fn packed(wire: &Range<usize>, gaps: usize) -> Option<usize> {
    let word = wire.start.div_ceil(BITS);
    (word + gaps <= wire.end / BITS).then_some(word)
}

const _: () = assert!(pmtud::MAX_PMTU < (WORDS * BITS) as u64);
