use crate::codec;
use dope_sys::ring;
use std::ops;

/// an ACK frame, iterates ranges from the highest (RFC 9000, 19.3)
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Ack<'a> {
    delay: u64,
    low: u64,
    high: u64,
    first: bool,
    rest: codec::Reader<'a>,
}

impl<'a> Ack<'a> {
    pub(crate) fn read(input: &mut codec::Reader<'a>, ecn: bool) -> Result<Self, codec::Short> {
        let high = input.varint()?.get();
        let delay = input.varint()?.get();
        let count = input.varint()?.get();
        let low = high
            .checked_sub(input.varint()?.get())
            .ok_or(codec::Short)?;
        let pairs = *input;
        let mut edge = low;
        for _ in 0..count {
            let gap = input.varint()?.get();
            let len = input.varint()?.get();
            edge = edge.checked_sub(gap + 2 + len).ok_or(codec::Short)?;
        }
        let rest = codec::Reader(&pairs.0[..pairs.left() - input.left()]);
        if ecn {
            for _ in 0..3 {
                input.varint()?;
            }
        }
        Ok(Self {
            delay,
            low,
            high,
            first: true,
            rest,
        })
    }

    pub(crate) const fn top(&self) -> u64 {
        self.high
    }

    pub(crate) const fn delay(&self) -> u64 {
        self.delay
    }

    pub(super) fn write(&self, out: &mut codec::Writer<'_>) -> Result<(), ring::Full> {
        use crate::codec::ACK;
        let mut count = 0;
        let mut runs = self.rest;
        while let (Ok(_), Ok(_)) = (runs.varint(), runs.varint()) {
            count += 1;
        }
        out.byte(ACK)?;
        for value in [self.high, self.delay, count, self.high - self.low] {
            use crate::codec::Varint;
            out.varint(Varint::most(value))?;
        }
        let mut rest = self.rest;
        while !rest.is_empty() {
            out.varint(rest.varint().or(Err(ring::Full))?)?;
        }
        Ok(())
    }
}

impl Iterator for Ack<'_> {
    type Item = ops::Range<u64>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.first {
            self.first = false;
            return Some(self.low..self.high + 1);
        }
        let high = self.low - self.rest.varint().ok()?.get() - 2;
        self.low = high - self.rest.varint().ok()?.get();
        Some(self.low..high + 1)
    }
}
