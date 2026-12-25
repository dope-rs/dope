use crate::kernel;
use o3::proof::range;
use std::{cell, error, fmt, marker};

mod timespec;

pub use timespec::Timespec;

/// nanoseconds, as a unit
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum Nanos {}

/// milliseconds, as a unit
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum Millis {}

/// seconds, as a unit
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum Seconds {}

/// unit-branded ticks elapsed since the Unix epoch
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub struct Unix<U>(u64, marker::PhantomData<cell::Cell<U>>);

impl<U> Unix<U> {
    pub const fn new(ticks: u64) -> Self {
        Self(ticks, marker::PhantomData)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

impl Unix<Nanos> {
    pub const fn to_millis(&self) -> Unix<Millis> {
        use std::time::Duration;
        const MILLI: u64 = Duration::from_millis(1).as_nanos() as u64;
        Unix::new(self.0 / MILLI)
    }

    pub const fn to_secs(&self) -> Unix<Seconds> {
        Unix::new(self.0 / Timespec::SECOND)
    }
}

impl From<(i64, u32)> for Unix<Nanos> {
    /// of seconds and nanoseconds; what was before 1970 is 1970
    fn from((second, nanos): (i64, u32)) -> Self {
        match u64::try_from(second) {
            Ok(second) => Self::new(second.saturating_mul(Timespec::SECOND) + u64::from(nanos)),
            Err(_before) => Self::new(0),
        }
    }
}

/// why the watchdog could not start
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Watchdog {
    Range { deadline: range::Tenure },
    Platform { deadline: range::Tenure },
    Create(kernel::Error),
    Arm(kernel::Error),
}

impl fmt::Display for Watchdog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Range { .. } => f.write_str("the period is longer than a timer can wait"),
            Self::Platform { .. } => f.write_str("this system has no timer that ends a process"),
            Self::Create(cause) => write!(f, "cannot create the timer: {cause}"),
            Self::Arm(cause) => write!(f, "cannot start the timer: {cause}"),
        }
    }
}

impl error::Error for Watchdog {}

const _: () = {
    use std::mem::needs_drop;
    assert!(size_of::<Watchdog>() == 24);
    assert!(align_of::<Watchdog>() == align_of::<range::Tenure>());
    assert!(size_of::<Unix<Nanos>>() == size_of::<u64>());
    assert!(align_of::<Unix<Nanos>>() == align_of::<u64>());
    assert!(!needs_drop::<Unix<Nanos>>());
};
