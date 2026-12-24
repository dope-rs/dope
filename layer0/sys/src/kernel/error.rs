use crate::kernel::{self, sealed::errno};
use std::{convert, error, fmt, io, num};

/// the errno of a failed call
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Error {
    /// EBADF: the descriptor is not open, or not for this use
    #[non_exhaustive]
    Closed,
    Native(kernel::raw::Native),
}

impl From<errno::Errno> for Error {
    fn from(code: errno::Errno) -> Self {
        use libc::EFAULT;
        match code {
            errno::Errno::EBADF => Self::Closed,
            errno::Errno::EFAULT => kernel::raw::Native::invalid(format_args!("errno {EFAULT}")),
            _ => Self::Native(kernel::raw::Native(code)),
        }
    }
}

impl From<io::Error> for Error {
    fn from(cause: io::Error) -> Self {
        match cause.raw_os_error().map(errno::Errno::new) {
            Some(Some(code)) => code.into(),
            Some(None) => kernel::raw::Native::invalid(format_args!("zero errno")),
            None => kernel::raw::Native::invalid(format_args!("missing errno")),
        }
    }
}

impl From<Error> for io::Error {
    fn from(cause: Error) -> Self {
        Self::from_raw_os_error(num::NonZeroI32::from(cause).get())
    }
}

impl From<Error> for num::NonZeroI32 {
    fn from(cause: Error) -> Self {
        let code = match cause {
            Error::Closed => errno::Errno::EBADF,
            Error::Native(kernel::raw::Native(code)) => code,
        };
        code.0.get().cast_signed()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        io::Error::from(*self).fmt(f)
    }
}

impl error::Error for Error {}

impl From<convert::Infallible> for Error {
    fn from(never: convert::Infallible) -> Self {
        match never {}
    }
}

impl From<kernel::Resource> for Error {
    fn from(cause: kernel::Resource) -> Self {
        cause.0
    }
}

impl Error {
    const fn fixed<const N: u64>() -> Self {
        const {
            use crate::Positive;
            use libc::{EBADF, EFAULT};
            assert!(N != EBADF as u64 && N != EFAULT as u64);
            Self::Native(kernel::raw::Native(errno::Errno(Positive::fixed::<N>())))
        }
    }

    pub const EPERM: Self = Self::fixed::<{ libc::EPERM as u64 }>();
    pub const ENOENT: Self = Self::fixed::<{ libc::ENOENT as u64 }>();
    pub const EINTR: Self = Self::fixed::<{ libc::EINTR as u64 }>();
    pub const EIO: Self = Self::fixed::<{ libc::EIO as u64 }>();
    pub const EAGAIN: Self = Self::fixed::<{ libc::EAGAIN as u64 }>();
    pub const ENOMEM: Self = Self::fixed::<{ libc::ENOMEM as u64 }>();
    pub const EACCES: Self = Self::fixed::<{ libc::EACCES as u64 }>();
    pub const EBUSY: Self = Self::fixed::<{ libc::EBUSY as u64 }>();
    pub const EEXIST: Self = Self::fixed::<{ libc::EEXIST as u64 }>();
    pub const EXDEV: Self = Self::fixed::<{ libc::EXDEV as u64 }>();
    pub const ENOTDIR: Self = Self::fixed::<{ libc::ENOTDIR as u64 }>();
    pub const EINVAL: Self = Self::fixed::<{ libc::EINVAL as u64 }>();
    pub const ENFILE: Self = Self::fixed::<{ libc::ENFILE as u64 }>();
    pub const EMFILE: Self = Self::fixed::<{ libc::EMFILE as u64 }>();
    pub const ENOSPC: Self = Self::fixed::<{ libc::ENOSPC as u64 }>();
    pub const EPIPE: Self = Self::fixed::<{ libc::EPIPE as u64 }>();
    pub const ENOLCK: Self = Self::fixed::<{ libc::ENOLCK as u64 }>();
    pub const ENAMETOOLONG: Self = Self::fixed::<{ libc::ENAMETOOLONG as u64 }>();
    pub const ELOOP: Self = Self::fixed::<{ libc::ELOOP as u64 }>();
    pub const ETIME: Self = Self::fixed::<{ libc::ETIME as u64 }>();
    pub const EPROTO: Self = Self::fixed::<{ libc::EPROTO as u64 }>();
    pub const ENOTSOCK: Self = Self::fixed::<{ libc::ENOTSOCK as u64 }>();
    pub const EMSGSIZE: Self = Self::fixed::<{ libc::EMSGSIZE as u64 }>();
    pub const ENOPROTOOPT: Self = Self::fixed::<{ libc::ENOPROTOOPT as u64 }>();
    pub const EOPNOTSUPP: Self = Self::fixed::<{ libc::EOPNOTSUPP as u64 }>();
    pub const EADDRINUSE: Self = Self::fixed::<{ libc::EADDRINUSE as u64 }>();
    pub const EADDRNOTAVAIL: Self = Self::fixed::<{ libc::EADDRNOTAVAIL as u64 }>();
    pub const ENOSYS: Self = Self::fixed::<{ libc::ENOSYS as u64 }>();
    pub const ENETDOWN: Self = Self::fixed::<{ libc::ENETDOWN as u64 }>();
    pub const ENETUNREACH: Self = Self::fixed::<{ libc::ENETUNREACH as u64 }>();
    pub const ECONNABORTED: Self = Self::fixed::<{ libc::ECONNABORTED as u64 }>();
    pub const ECONNRESET: Self = Self::fixed::<{ libc::ECONNRESET as u64 }>();
    pub const ENOBUFS: Self = Self::fixed::<{ libc::ENOBUFS as u64 }>();
    pub const EISCONN: Self = Self::fixed::<{ libc::EISCONN as u64 }>();
    pub const ETIMEDOUT: Self = Self::fixed::<{ libc::ETIMEDOUT as u64 }>();
    pub const ECONNREFUSED: Self = Self::fixed::<{ libc::ECONNREFUSED as u64 }>();
    pub const EHOSTDOWN: Self = Self::fixed::<{ libc::EHOSTDOWN as u64 }>();
    pub const EHOSTUNREACH: Self = Self::fixed::<{ libc::EHOSTUNREACH as u64 }>();
    pub const EALREADY: Self = Self::fixed::<{ libc::EALREADY as u64 }>();
    pub const EINPROGRESS: Self = Self::fixed::<{ libc::EINPROGRESS as u64 }>();
    pub const ECANCELED: Self = Self::fixed::<{ libc::ECANCELED as u64 }>();

    pub(crate) fn assess(self) -> Result<Self, kernel::Resource> {
        match self {
            Self::EMFILE | Self::ENFILE | Self::ENOMEM | Self::ENOBUFS | Self::ENOLCK => {
                Err(kernel::Resource(self))
            }
            _ => Ok(self),
        }
    }

    pub(crate) fn is_retry(self) -> bool {
        const ENONET: Error = Error::fixed::<64>();
        self == ENONET
            || matches!(
                self,
                Self::ENETDOWN
                    | Self::EPROTO
                    | Self::ENOPROTOOPT
                    | Self::EHOSTDOWN
                    | Self::EHOSTUNREACH
                    | Self::EOPNOTSUPP
                    | Self::ENETUNREACH
            )
    }

    #[cold]
    #[inline(never)]
    pub(crate) fn negative(raw: libc::c_long) -> Self {
        use o3::proof::range::{Degree, Fitted};
        use std::num::NonZeroU32;
        match Fitted::<NonZeroU32, Degree<4095>>::try_new(raw.wrapping_neg()) {
            Ok(code) => errno::Errno(code.fit()).into(),
            Err(cause) => {
                kernel::raw::Native::invalid(format_args!("negative errno {raw} {cause:?}"))
            }
        }
    }
}
