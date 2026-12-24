use crate::path;
use std::time;

/// initial round-trip time in microseconds (RFC 9002, 6.2.2)
const FIRST: u32 = 333_000;

/// round-trip time and probe timeout; methods use nanoseconds (RFC 9002, 5 and 6.2)
#[derive(Clone, Debug)]
pub(crate) struct Trip {
    pub(super) first: u64,
    pub(super) least: u32,
    pub(super) smooth: u32,
    last: u32,
    vary: u32,
    delay: u32,
    exponent: u8,
    shift: u8,
}

impl Trip {
    pub(super) const NEW: Self = Self {
        first: u64::MAX,
        least: u32::MAX,
        smooth: 0,
        last: FIRST,
        vary: 0,
        delay: path::Seen::DELAY as u32 * 1000,
        exponent: path::Seen::EXPONENT,
        shift: 0,
    };

    pub(crate) const fn peer(&mut self, delay: u16, exponent: u8) {
        self.delay = delay as u32 * 1000;
        self.exponent = exponent;
    }

    pub(super) fn hear(&mut self, last: u32, delay: u64, now: u64) {
        self.last = last;
        self.least = self.least.min(last);
        if self.smooth == 0 {
            self.first = now;
            self.smooth = last;
            self.vary = last / 2;
            return;
        }
        let last = u64::from(last);
        let max = u64::from(self.delay);
        let delay = (delay.min(max) << self.exponent).min(max);
        let this = if delay <= last - u64::from(self.least) {
            last - delay
        } else {
            last
        };
        let old = u64::from(self.smooth);
        self.vary = ((3 * u64::from(self.vary) + old.abs_diff(this)) / 4) as u32;
        self.smooth = ((7 * old + this) / 8) as u32;
    }

    pub(super) const fn cost(&self, size: u16) -> u64 {
        size as u64 * 800 * self.smooth as u64
    }

    pub(super) fn base(&self, app: bool) -> u64 {
        if self.smooth == 0 {
            return 3 * 1000 * u64::from(FIRST);
        }
        let delay = if app { self.delay } else { 0 };
        (u64::from(self.smooth) + (4 * u64::from(self.vary)).max(1000) + u64::from(delay)) * 1000
    }

    pub(crate) fn loss(&self) -> u64 {
        (u64::from(self.smooth.max(self.last)) * 1125).max(1_000_000)
    }

    pub(crate) fn probe(&self, app: bool) -> u64 {
        (self.base(app) << self.shift).min(60_000_000_000)
    }

    pub(crate) fn rest(&self) -> u64 {
        3 * self.base(true)
    }

    pub(crate) const fn again(&mut self) {
        if self.shift < 16 {
            self.shift += 1;
        }
    }

    pub(crate) const fn heard(&mut self) {
        self.shift = 0;
    }

    pub(crate) fn time(&self) -> Option<time::Duration> {
        let micros = u64::from(self.smooth);
        (micros != 0).then(|| time::Duration::from_micros(micros))
    }
}
