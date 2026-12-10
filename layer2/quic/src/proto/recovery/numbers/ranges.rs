use std::{cmp::Ordering, mem};

use crate::wire::packet::header;

use crate::{
    proto::recovery::numbers,
    wire::{frame, varint},
};

const MAX_ACK_INTERVALS: usize = frame::MAX_ADDITIONAL_ACK_RANGES + 1;
const WINDOW_BITS: usize = MAX_ACK_INTERVALS * 2 - 1;
const WINDOW_WORDS: usize = WINDOW_BITS.div_ceil(u64::BITS as usize);

/// Fixed receive history shared by replay rejection and ACK generation.
/// Numbers below `base()` are retired; QUIC retransmits frames under new packet
/// numbers, so bounded reordering cannot make old packets fresh again.
pub(super) struct Window {
    words: [u64; WINDOW_WORDS],
    pub(super) largest: header::Number,
    first_range: u16,
}

impl Default for Window {
    fn default() -> Self {
        Self {
            words: [0; WINDOW_WORDS],
            largest: header::Number::ZERO,
            first_range: 0,
        }
    }
}

/// Borrowed ACK description. Its lifetime prevents the receive window from
/// advancing between range selection and wire encoding.
pub(crate) struct AckView<'space> {
    pub(crate) largest: varint::VarInt,
    pub(crate) delay: varint::VarInt,
    pub(crate) first_range: varint::VarInt,
    pub(crate) additional: Iter<'space>,
}

impl AckView<'_> {
    pub(super) fn spare(&self, room: usize) -> Option<usize> {
        let header = 2
            + self.largest.encoded_len()
            + self.delay.encoded_len()
            + self.first_range.encoded_len();
        room.checked_sub(usize::from(header))
    }
}

impl Window {
    fn bit_index(pn: u64) -> (usize, u64) {
        let slot = (pn % WINDOW_BITS as u64) as usize;
        (slot / u64::BITS as usize, 1 << (slot % u64::BITS as usize))
    }

    fn is_set(&self, pn: u64) -> bool {
        let (word, bit) = Self::bit_index(pn);
        self.words[word] & bit != 0
    }

    fn base(&self) -> u64 {
        self.largest.get().saturating_sub(WINDOW_BITS as u64 - 1)
    }

    fn clear(&mut self, base: u64, end: u64) {
        if base == end {
            return;
        }
        let (first, low) = Self::bit_index(base);
        let (last, high) = Self::bit_index(end - 1);
        let before = low - 1;
        let after = !(high | (high - 1));
        if first == last {
            if low <= high {
                self.words[first] &= before | after;
                return;
            }
            self.words[first] &= before & after;
        } else {
            self.words[first] &= before;
            self.words[last] &= after;
        }
        let mut word = first;
        loop {
            word = (word + 1) % WINDOW_WORDS;
            if word == last {
                break;
            }
            self.words[word] = 0;
        }
    }

    fn before(&self, end: u64) -> Iter<'_> {
        Iter {
            words: &self.words,
            base: self.base(),
            end,
        }
    }

    pub(super) fn is_fresh(&self, pn: header::Number) -> bool {
        let raw = pn.get();
        pn > self.largest || raw >= self.base() && !self.is_set(raw)
    }

    pub(super) fn insert(&mut self, numbers::Fresh(pn): numbers::Fresh, expected: u64) -> Ordering {
        let raw = pn.get();
        let order = raw.cmp(&expected);
        let base = expected.saturating_sub(WINDOW_BITS as u64);
        if order.is_ge() {
            self.largest = pn;
            if expected != 0 {
                if order.is_eq() {
                    if self.first_range == (WINDOW_BITS - 1) as u16 {
                        return order;
                    }
                    self.first_range += 1;
                } else {
                    let retired = raw.saturating_sub(WINDOW_BITS as u64);
                    if retired - base >= (WINDOW_BITS - 1) as u64 {
                        self.words.fill(0);
                    } else {
                        self.clear(base, retired.min(expected));
                    }
                    self.first_range = 0;
                }
            }
        } else if raw + 1 == self.largest.get() - u64::from(self.first_range) {
            self.first_range += 1 + self.before(raw).run(u64::MAX);
        }
        let (word, bit) = Self::bit_index(raw);
        self.words[word] |= bit;
        order
    }

    pub(super) fn ack(&self) -> AckView<'_> {
        let largest = self.largest;
        AckView {
            largest: varint::VarInt::from(largest),
            delay: varint::VarInt::ZERO,
            first_range: varint::VarInt::from_u16(self.first_range),
            additional: self.before(largest.get() - u64::from(self.first_range)),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Iter<'space> {
    words: &'space [u64; WINDOW_WORDS],
    base: u64,
    end: u64,
}

/// Exact number of additional ACK ranges selected for one frame.
#[repr(transparent)]
pub(crate) struct Count(u16);

impl Count {
    pub(crate) const fn get(self) -> u16 {
        self.0
    }

    fn extra(count: usize) -> usize {
        usize::from(count >= 64)
    }
}

impl Iter<'_> {
    /// High bits in descending packet-number order, clipped at the window base.
    fn word(&self) -> Option<(u64, u32)> {
        if self.end == self.base {
            return None;
        }
        let slot = ((self.end - 1) % WINDOW_BITS as u64) as usize;
        let shift = u64::BITS - 1 - (slot % u64::BITS as usize) as u32;
        let width = (self.end - self.base).min(u64::from(u64::BITS - shift)) as u32;
        Some((self.words[slot / u64::BITS as usize] << shift, width))
    }

    fn run(&mut self, mask: u64) -> u16 {
        let end = self.end;
        while let Some((word, width)) = self.word() {
            let take = (word ^ mask).leading_zeros().min(width);
            self.end -= u64::from(take);
            if take < width {
                break;
            }
        }
        (end - self.end) as u16
    }

    /// Each gap or run needs at most one wire byte per packet it covers.
    fn maximum(&self) -> usize {
        let span = (self.end - self.base) as usize;
        span + Count::extra(span / 2)
    }

    pub(crate) fn is_full(self, room: usize) -> bool {
        room <= self.maximum() && self.fit(room).1 == room
    }

    /// Only a run crossing a word boundary can need two bytes. A trailing gap is omitted.
    pub(crate) fn select<const SIZED: bool>(mut self, room: usize) -> (Count, usize) {
        if room < self.maximum() {
            return self.fit(room);
        }
        let mut ranges = 0;
        let mut previous = 0;
        let mut edge = self.end;
        let mut wide = 0;
        while let Some((word, width)) = self.word() {
            self.end -= u64::from(width);
            let shift = u64::BITS - width;
            let prior = word >> 1 | previous;
            ranges += ((word & !prior) >> shift).count_ones() as u16;
            if SIZED {
                let flips = (word ^ prior) >> shift;
                if flips != 0 {
                    let first = self.end + u64::from(u64::BITS - flips.leading_zeros());
                    wide += usize::from(edge - first > 64);
                    edge = self.end + u64::from(flips.trailing_zeros() + 1);
                }
            }
            previous = word << (width - 1) & (1 << 63);
        }
        let bytes = if SIZED {
            wide += usize::from(previous != 0 && edge - self.base > 64);
            let count = usize::from(ranges);
            2 * count + wide + Count::extra(count)
        } else {
            0
        };
        (Count(ranges), bytes)
    }

    /// Room beyond the minimum ACK header, including growth of its range count.
    /// Pairs ending at a one-to-zero transition in this word take two bytes each.
    fn fit(mut self, room: usize) -> (Count, usize) {
        let mut ranges = 0;
        let mut used = 0;
        while room - used >= 2 + Count::extra(ranges + 1) {
            let Some((word, width)) = self.word() else {
                break;
            };
            let ends = ((word >> 1) & !word) >> (u64::BITS - width);
            if ends != 0 {
                let pairs = ends.count_ones() as usize;
                let left = room - used;
                let max = pairs.min(left / 2);
                let take = max.min((left - Count::extra(ranges + max)) / 2);
                ranges += take;
                used += 2 * take;
                if take < pairs {
                    break;
                }
                self.end -= u64::from(width - ends.trailing_zeros() - 1);
            } else {
                let Some((gap, range)) = self.next() else {
                    break;
                };
                let size = usize::from(gap.encoded_len() + range.encoded_len());
                if used + size + Count::extra(ranges + 1) > room {
                    break;
                }
                ranges += 1;
                used += size;
            }
        }
        (Count(ranges as u16), used + Count::extra(ranges))
    }
}

impl Iterator for Iter<'_> {
    type Item = (varint::VarInt, varint::VarInt);

    fn next(&mut self) -> Option<Self::Item> {
        let gap = self.run(0);
        if self.end == self.base {
            return None;
        }
        Some((
            varint::VarInt::from_u16(gap - 1),
            varint::VarInt::from_u16(self.run(u64::MAX) - 1),
        ))
    }
}

const _: () = assert!(mem::size_of::<Window>() <= 96);
const _: () = assert!(mem::size_of::<Iter<'_>>() <= 3 * mem::size_of::<usize>());
const _: () = assert!(!mem::needs_drop::<Window>());
const _: () = assert!(!mem::needs_drop::<Iter<'_>>());
const _: () = assert!(MAX_ACK_INTERVALS <= u16::MAX as usize);
const _: () = assert!(WINDOW_BITS <= 16_384);
const _: () = assert!(size_of::<Count>() == size_of::<u16>());
const _: () = assert!(!mem::needs_drop::<Count>());
