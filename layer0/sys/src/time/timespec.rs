use std::time;

/// a time as the kernel reads and writes it
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Timespec(libc::timespec);

impl Timespec {
    pub(crate) const SECOND: u64 = time::Duration::from_secs(1).as_nanos() as u64;

    pub const ZERO: Self = Self::new(0);

    pub const fn new(nanos: u64) -> Self {
        Self(libc::timespec {
            tv_sec: (nanos / Self::SECOND) as _,
            tv_nsec: (nanos % Self::SECOND) as _,
        })
    }

    pub const fn nanos(self) -> u64 {
        self.0.tv_sec as u64 * Self::SECOND + self.0.tv_nsec as u64
    }
}

impl From<Timespec> for libc::timespec {
    fn from(time: Timespec) -> Self {
        time.0
    }
}

impl TryFrom<time::Duration> for Timespec {
    type Error = time::Duration;

    fn try_from(span: time::Duration) -> Result<Self, Self::Error> {
        use libc::time_t;
        Ok(Self(libc::timespec {
            tv_sec: time_t::try_from(span.as_secs()).or(Err(span))?,
            tv_nsec: span.subsec_nanos() as _,
        }))
    }
}
