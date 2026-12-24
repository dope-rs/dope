use crate::timer;
use std::{num, ops, time};

pub(super) const MILLI: u64 = 1_000_000;
const PART: u32 = 20;

/// a moment on the monotonic clock
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Tick(num::NonZeroU64);

impl Tick {
    const MOST: u64 = ((1 << (u64::BITS - PART)) - 1) * MILLI;

    /// `ns` nanoseconds on that clock
    pub const fn new(ns: u64) -> Self {
        let word = ((ns / MILLI) << PART) | (ns % MILLI);
        match num::NonZeroU64::new(word) {
            Some(word) => Self(word),
            None => Self(num::NonZeroU64::MIN),
        }
    }

    pub fn now() -> Self {
        use dope_sys::System;
        Self::new(System::mono())
    }

    pub(super) const fn ms(self) -> u64 {
        self.0.get() >> PART
    }

    pub const fn ns(self) -> u64 {
        self.ms() * MILLI + (self.0.get() & ((1 << PART) - 1))
    }

    pub const fn since(self, begin: Self) -> timer::Span {
        timer::Span(self.0.get().saturating_sub(begin.0.get()) >> PART)
    }

    pub const fn after(self, span: timer::Span) -> timer::Due {
        timer::Due(self.ms().saturating_add(span.0).saturating_add(1))
    }

    /// the deadline that has `rest` left
    pub const fn until(self, rest: timer::Span) -> timer::Due {
        timer::Due(self.ms().saturating_add(rest.0))
    }
}

impl ops::Add<time::Duration> for Tick {
    type Output = Self;

    fn add(self, span: time::Duration) -> Self {
        let ns = u128::from(self.ns()) + span.as_nanos();
        Self::new(ns.min(Self::MOST.into()) as u64)
    }
}

const _: () = assert!(size_of::<Tick>() == 8 && size_of::<Option<Tick>>() == 8);
