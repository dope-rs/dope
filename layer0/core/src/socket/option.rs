use dope_sys::socket::option;
use o3::proof::range;
use std::{num, os::fd, time};

const MOST: usize = 32_767;

/// received and sent bytes that the kernel holds of a connection, before it counts them twice
const ROOM: [libc::c_int; 2] = [8 << 10, 2_304];

/// whole seconds, 1 to 32767
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(transparent)]
pub struct Period(range::Fitted<num::NonZeroU32, range::Degree<MOST>>);

/// options set on a stream before its first use
#[derive(Clone, Copy)]
pub struct Set(option::Values);

/// a period out of range
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Error {
    pub actual: time::Duration,
    pub maximum: time::Duration,
}

impl Set {
    pub const EMPTY: Self = Self(option::Values {
        unsent: None,
        alive: None,
        room: None,
    });

    /// for accepted connections: TCP_NODELAY, and little in the kernel until they have a loan for more
    pub fn serve(idle: Option<Period>) -> Self {
        Self::new(idle, Some(32 * 1024), Some(ROOM))
    }

    /// for dialled connections
    pub(crate) fn alive(idle: Option<Period>) -> Self {
        Self::new(idle, None, None)
    }

    /// `idle`: silence before the first of three keepalive probes
    fn new(
        idle: Option<Period>,
        unsent: Option<libc::c_int>,
        room: Option<[libc::c_int; 2]>,
    ) -> Self {
        let alive = idle.map(|idle| {
            let spans = [idle, idle.min(Period::fixed::<60>())];
            spans.map(|span| span.0.get().get().cast_signed())
        });
        Self(option::Values {
            unsent,
            alive,
            room,
        })
    }

    pub(crate) const fn values(&self) -> &option::Values {
        &self.0
    }

    pub(super) fn apply(&self, fd: fd::BorrowedFd<'_>) -> Result<(), option::Failure> {
        use dope_sys::socket::option::Source;
        use native::Host;
        Ok(Host::all(fd, &self.0)?)
    }
}

impl Period {
    /// 1 to 32767 seconds
    ///
    /// ```compile_fail,E0080
    /// use dope::socket::option;
    ///
    /// option::Period::fixed::<32_768>();
    /// ```
    pub const fn fixed<const SECS: u64>() -> Self {
        Self(range::Fitted::fixed::<SECS>())
    }
}

impl TryFrom<time::Duration> for Period {
    type Error = Error;

    fn try_from(actual: time::Duration) -> Result<Self, Error> {
        let seconds = u128::from(actual.as_secs()) + u128::from(actual.subsec_nanos() != 0);
        match range::Fitted::try_new(seconds) {
            Ok(count) => Ok(Self(count)),
            Err(_bounds) => Err(Error {
                actual,
                maximum: time::Duration::from_secs(MOST as u64),
            }),
        }
    }
}
