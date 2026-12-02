use std::num;
use std::time;

/// Endpoint-wide policy for bounded rotation of live local connection IDs.
/// It retains no connection handle, packet owner, borrow, or side table.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Rotation {
    interval_ns: Option<num::NonZero<u64>>,
    scan_budget: num::NonZero<u16>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Interval { actual: u128, maximum: u64 },
}

impl Rotation {
    pub const fn disabled() -> Self {
        Self {
            interval_ns: None,
            scan_budget: num::NonZero::<u16>::MIN,
        }
    }

    pub fn try_periodic(
        interval: time::Duration,
        budget: num::NonZero<u16>,
    ) -> Result<Self, Error> {
        let actual = interval.as_nanos();
        let Ok(period) = u64::try_from(actual).and_then(num::NonZero::<u64>::try_from) else {
            return Err(Error::Interval {
                actual,
                maximum: u64::MAX,
            });
        };
        Ok(Self::from_nanos(period, budget))
    }

    pub const fn from_nanos(period: num::NonZero<u64>, budget: num::NonZero<u16>) -> Self {
        Self {
            interval_ns: Some(period),
            scan_budget: budget,
        }
    }

    pub const fn is_enabled(self) -> bool {
        self.interval_ns.is_some()
    }

    pub const fn scan_budget(self) -> num::NonZero<u16> {
        self.scan_budget
    }

    pub fn interval(self) -> Option<time::Duration> {
        self.interval_ns
            .map(|interval| time::Duration::from_nanos(interval.get()))
    }

    pub(crate) fn schedule_at(self, now: time::Instant) -> Schedule {
        let (period, deadline) = match self.interval_ns {
            Some(period) => {
                let interval = time::Duration::from_nanos(period.get());
                let deadline = now.checked_add(interval);
                (period, deadline)
            }
            None => (num::NonZero::<u64>::MIN, None),
        };
        Schedule {
            interval_ns: period,
            scan_budget: self.scan_budget,
            deadline,
            cursor: 0,
        }
    }
}

/// Owner-free, allocation-free state of one endpoint's periodic CID sweep.
pub struct Schedule {
    pub(crate) deadline: Option<time::Instant>,
    pub(crate) interval_ns: num::NonZero<u64>,
    pub(crate) cursor: u16,
    pub(crate) scan_budget: num::NonZero<u16>,
}

impl Schedule {
    pub const fn deadline(&self) -> Option<time::Instant> {
        self.deadline
    }

    /// Permanently retires the periodic maintenance owner at endpoint
    /// shutdown. An installed endpoint has a single lifecycle, so no restart
    /// can follow this transition.
    pub(crate) fn seal(&mut self) {
        self.deadline = None;
        self.cursor = 0;
    }
}

const _: () = {
    assert!(std::mem::size_of::<Rotation>() <= 2 * std::mem::size_of::<usize>());
    assert!(!std::mem::needs_drop::<Rotation>());
    assert!(std::mem::size_of::<Schedule>() <= 4 * std::mem::size_of::<usize>());
    assert!(!std::mem::needs_drop::<Schedule>());
};
