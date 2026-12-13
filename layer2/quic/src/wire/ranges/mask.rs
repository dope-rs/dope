use crate::proto::recovery::pmtud;
use crate::wire::ranges::{MAX, inserts::Part};
use o3::alloc;
use std::{ops::Range, slice};

const BITS: usize = u32::BITS as usize;
const WORDS: usize = (u16::MAX as usize + 1) / BITS;

/// Disjoint wire payloads own their byte positions. Sparse cuts fit in whole
/// words within a frame; densely fragmented frames use one bit per position.
pub(crate) struct Mask(Box<[u32; WORDS]>);

#[derive(Clone, Copy, Default)]
pub(super) struct Cuts {
    first: u16,
    pairs: u8,
    dense: bool,
}

pub(super) struct Spans<'a> {
    words: slice::Iter<'a, u32>,
    cuts: Cuts,
    bits: u32,
    end: usize,
    bytes: u16,
}

impl Mask {
    pub(crate) fn try_new() -> Result<Self, alloc::Exhausted> {
        Ok(Self(alloc::Global.try_filled(0)?))
    }

    pub(super) fn record(&mut self, wire: Range<usize>, parts: &[Part]) -> Cuts {
        let [first, rest @ ..] = parts else {
            return Cuts::default();
        };
        let first = first.range().start;
        let Some(last) = rest.last() else {
            return Cuts::one(first);
        };
        let word = wire.start.div_ceil(BITS);
        let cuts = Cuts {
            first: first as u16,
            pairs: rest.len() as u8,
            dense: word + rest.len() > wire.end / BITS,
        };
        let pairs = parts.array_windows::<2>();
        if !cuts.dense {
            for (slot, pair) in self.0[word..word + rest.len()].iter_mut().zip(pairs) {
                *slot = ((pair[0].range().end as u32) << 16) | pair[1].range().start as u32;
            }
            return cuts;
        }
        let base = wire.start;
        let low = base + first;
        let high = base + last.range().start;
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
        cuts
    }
}

impl Cuts {
    pub(super) fn one(first: usize) -> Self {
        Self {
            first: first as u16,
            ..Self::default()
        }
    }

    pub(super) fn spans(self, mask: &Mask, wire: Range<usize>, bytes: u16) -> Spans<'_> {
        let (words, bits, end) = if self.dense {
            let low = wire.start + usize::from(self.first);
            let next = low / BITS + 1;
            let bits = mask.0[next - 1] & (u32::MAX << (low % BITS));
            (
                &mask.0[next..wire.end.div_ceil(BITS)],
                bits,
                next * BITS - wire.start,
            )
        } else {
            let word = wire.start.div_ceil(BITS);
            (&mask.0[word..word + usize::from(self.pairs)], 0, 0)
        };
        Spans {
            words: words.iter(),
            bits,
            end,
            cuts: self,
            bytes,
        }
    }
}

impl Spans<'_> {
    fn edge(&mut self) -> Option<u16> {
        while self.bits == 0 {
            self.bits = *self.words.next()?;
            self.end += BITS;
        }
        let bit = self.bits.trailing_zeros() as usize;
        self.bits &= self.bits - 1;
        Some((self.end + bit - BITS) as u16)
    }

    pub(super) fn pieces(&self) -> usize {
        usize::from(self.cuts.pairs) + usize::from(self.bytes != 0)
    }
}

impl Iterator for Spans<'_> {
    type Item = Range<usize>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.bytes == 0 {
            return None;
        }
        let start = self.cuts.first;
        let end = if self.cuts.pairs == 0 {
            start + self.bytes
        } else {
            self.cuts.pairs -= 1;
            let (end, first) = if self.cuts.dense {
                (self.edge()?, self.edge()?)
            } else {
                let &pair = self.words.next()?;
                ((pair >> 16) as u16, pair as u16)
            };
            self.cuts.first = first;
            end
        };
        self.bytes -= end - start;
        Some(usize::from(start)..usize::from(end))
    }
}

const _: () = {
    assert!(pmtud::MAX_PMTU < (WORDS * BITS) as u64);
    assert!(MAX <= u8::MAX as usize + 1);
};
