use crate::timer;

/// a deadline, or never
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct Due(pub(super) u64);

impl Due {
    pub const NONE: Self = Self(u64::MAX);
    pub const PAST: Self = Self(0);
    pub const LAST: Self = Self(u64::MAX - 1);

    pub const fn is_none(self) -> bool {
        self.0 == Self::NONE.0
    }

    pub const fn rest(self, now: timer::Tick) -> timer::Span {
        if self.is_none() {
            return timer::Span::NEVER;
        }
        timer::Span(self.0.saturating_sub(now.ms()))
    }

    /// in nanoseconds of the monotonic clock
    pub(crate) const fn ns(self) -> u64 {
        use crate::timer::tick::MILLI;
        self.0.saturating_mul(MILLI)
    }

    pub const fn is_past(self, now: timer::Tick) -> bool {
        self.0 <= now.ms()
    }

    pub const fn or(self, other: Self) -> Self {
        if self.is_none() { other } else { self }
    }

    /// a bit for each of the 64 that is past, and the earliest of the rest
    pub fn split(dues: &[Self; 64], now: timer::Tick) -> (u64, Self) {
        let (mut past, mut first) = (0, Self::NONE);
        for (at, due) in dues.iter().enumerate() {
            let is_past = due.is_past(now);
            past |= u64::from(is_past) << at;
            first = first.min(if is_past { Self::NONE } else { *due });
        }
        (past, first)
    }
}

const _: () = assert!(size_of::<Due>() == 8);
