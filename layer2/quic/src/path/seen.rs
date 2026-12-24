use crate::codec;
use dope::timer;
use std::ops;

/// received packet numbers and the ACK for them (RFC 9000, 13.2)
#[derive(Debug)]
pub(crate) struct Seen {
    first: u64,
    next: u64,
    older: Vec<ops::Range<u64>>,
    floor: u64,
    at: u64,
    asks: u32,
    soon: bool,
    due: timer::Due,
}

impl Seen {
    /// longest ACK delay in milliseconds
    pub(crate) const DELAY: u16 = 25;
    /// ack_delay_exponent: delays are in units of 2^this microseconds
    pub(crate) const EXPONENT: u8 = 3;
    const RANGES: usize = 32;
    pub(crate) const NEW: Self = Self {
        first: 0,
        next: 0,
        older: Vec::new(),
        floor: 0,
        at: 0,
        asks: 0,
        soon: false,
        due: timer::Due::NONE,
    };

    pub(crate) const fn next(&self) -> u64 {
        self.next
    }

    pub(crate) fn is_new(&self, number: u64) -> bool {
        number >= self.next
            || (number < self.first
                && number >= self.floor
                && self
                    .older
                    .get(self.index(number))
                    .is_none_or(|run| number >= run.end))
    }

    pub(crate) fn note(&mut self, number: u64, asks: bool, now: timer::Tick) {
        if asks && !self.soon {
            self.asks += 1;
            self.soon = self.asks == 2 || number != self.next;
            if !self.soon {
                use dope::timer::Span;
                self.due = now.after(Span::ms(u64::from(Self::DELAY) - 1));
            }
        }
        if number < self.next {
            self.join(number);
        } else {
            if number > self.next {
                if self.next != 0 {
                    self.insert(0, self.first..self.next);
                }
                self.first = number;
            }
            self.next = number + 1;
            self.at = now.ns();
        }
    }

    fn insert(&mut self, index: usize, run: ops::Range<u64>) {
        if self.older.len() == Self::RANGES - 1 {
            if index == self.older.len() {
                self.floor = run.end;
                return;
            }
            if let Some(last) = self.older.pop() {
                self.floor = last.end;
            }
        }
        self.older.insert(index, run);
    }

    fn index(&self, number: u64) -> usize {
        self.older.partition_point(|run| run.start > number)
    }

    fn join(&mut self, number: u64) {
        let index = self.index(number);
        let (above, below) = self.older.split_at_mut(index);
        let start = above
            .last_mut()
            .map_or(&mut self.first, |run| &mut run.start);
        if let Some(run) = below.first_mut()
            && run.end == number
        {
            if *start == number + 1 {
                *start = run.start;
                self.older.remove(index);
            } else {
                run.end += 1;
            }
        } else if *start == number + 1 {
            *start = number;
        } else {
            self.insert(index, number..number + 1);
        }
    }

    pub(crate) const fn is_owed(&self) -> bool {
        self.asks != 0
    }

    pub(crate) const fn room(&self) -> u16 {
        if self.is_owed() {
            12 + 4 * self.older.len() as u16
        } else {
            0
        }
    }

    pub(crate) fn is_due(&self, now: timer::Tick) -> bool {
        self.soon || self.due.is_past(now)
    }

    pub(crate) const fn due(&self) -> timer::Due {
        self.due
    }

    /// writes the newest range, returns the offset of the range count
    fn top(&self, out: &mut codec::Writer<'_>, now: timer::Tick) -> Option<usize> {
        use crate::codec::ACK;
        let high = codec::Varint::new(self.next.checked_sub(1)?)?;
        let delay = codec::Varint::new((now.ns() - self.at) / (1000 << Self::EXPONENT))?;
        let first = codec::Varint::new(high.get() - self.first)?;
        out.byte(ACK).ok()?;
        out.varint(high).ok()?;
        out.varint(delay).ok()?;
        let at = out.at();
        out.byte(0).ok()?;
        out.varint(first).ok()?;
        Some(at)
    }

    pub(crate) fn write(&mut self, out: &mut codec::Writer<'_>, now: timer::Tick) -> Option<u64> {
        let start = out.at();
        let Some(at) = self.top(out, now) else {
            out.cut(start);
            return None;
        };
        if !self.older.is_empty() {
            const { assert!(Self::RANGES <= 64) }
            let mut low = self.first;
            let mut count = 0;
            for run in &self.older {
                let gap = codec::Varint::new(low - run.end - 1)?;
                let len = codec::Varint::new(run.end - run.start - 1)?;
                let end = out.at();
                if out.varint(gap).is_err() || out.varint(len).is_err() {
                    out.cut(end);
                    break;
                }
                count += 1;
                low = run.start;
            }
            out.patch(at, count);
        }
        self.asks = 0;
        self.soon = false;
        self.due = timer::Due::NONE;
        Some(self.next)
    }

    pub(crate) fn forget(&mut self, next: u64) {
        if next <= self.floor {
            return;
        }
        self.floor = next;
        if next >= self.first {
            self.older.clear();
            self.first = next.min(self.next - 1);
        } else {
            while let Some(run) = self.older.last_mut() {
                if run.end > next {
                    run.start = run.start.max(next);
                    break;
                }
                self.older.pop();
            }
        }
    }
}
