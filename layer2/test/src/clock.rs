use dope::timer;

/// points in time for tests
pub enum Clock {}

impl Clock {
    /// uptimes in milliseconds, one just before 32 bits overflow
    pub const AGES: [u64; 4] = {
        const DAY: u64 = 86_400_000;
        [1_000, 30 * DAY, (1 << 32) - 500, 3 * 365 * DAY]
    };

    /// nanoseconds since boot
    pub const fn at(ns: u64) -> timer::Tick {
        timer::Tick::new(ns)
    }

    /// milliseconds since boot
    pub const fn up(ms: u64) -> timer::Tick {
        Self::at(ms * 1_000_000)
    }

    /// milliseconds after a start beyond 32 bits
    pub const fn tick(ms: u64) -> timer::Tick {
        const START: u64 = 1 << 42;
        Self::up(START + ms)
    }

    /// `now` plus `rest`
    pub fn end(now: timer::Tick, rest: timer::Span) -> timer::Tick {
        use std::time::Duration;
        now + Duration::from_millis(rest.get())
    }
}
