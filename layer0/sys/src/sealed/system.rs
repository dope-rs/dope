use crate::{kernel, time};
use std::num;

const FILES: libc::c_int = libc::RLIMIT_NOFILE as libc::c_int;

/// clocks, entropy, limits and names of the system
pub enum System {}

impl System {
    /// nanoseconds on the monotonic clock
    #[inline]
    pub fn mono() -> u64 {
        use libc::CLOCK_MONOTONIC;
        Self::read(CLOCK_MONOTONIC)
    }

    /// the wall clock, read anew each time
    pub fn now() -> time::Unix<time::Nanos> {
        use libc::CLOCK_REALTIME;
        time::Unix::new(Self::read(CLOCK_REALTIME))
    }

    fn read(clock: libc::clockid_t) -> u64 {
        use crate::time::Timespec;
        let mut now = Timespec::ZERO;
        // SAFETY: a record that the call may write
        kernel::raw::Native::must(unsafe {
            use libc::clock_gettime;
            clock_gettime(clock, (&raw mut now).cast())
        });
        now.nanos()
    }

    /// fills the array with the system's random bytes
    pub fn fill<const N: usize>(bytes: &mut [u8; N]) -> Result<(), kernel::Error> {
        const { assert!(N <= 256) };
        // SAFETY: an exclusive array with its length
        kernel::raw::Native::zero(unsafe {
            use libc::getentropy;
            getentropy(bytes.as_mut_ptr().cast(), N)
        })
    }

    /// the limit on open files
    pub fn limit() -> Result<libc::rlimit, kernel::Error> {
        use crate::kernel::sealed::plain::getrlimit;
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        kernel::raw::Native::zero(getrlimit(FILES, &mut limit))?;
        Ok(limit)
    }

    pub fn raise(files: &libc::rlimit) -> Result<(), kernel::Error> {
        use crate::kernel::sealed::plain::setrlimit;
        kernel::raw::Native::zero(setrlimit(FILES, files))
    }

    /// grows the descriptor table now, so that it does not grow while serving
    pub fn widen(places: num::NonZeroU32) -> Result<(), kernel::Error> {
        use crate::{kernel::sealed::dup, socket::Domain};
        use libc::SOCK_STREAM;
        use std::os::fd::AsFd as _;
        let one = Domain::Unix.open(SOCK_STREAM, 0)?;
        match dup(one.as_fd(), (places.get() - 1).cast_signed()) {
            Ok(_) | Err(kernel::Error::EMFILE) => Ok(()),
            Err(cause) => Err(cause),
        }
    }

    /// returns free heap memory to the system, if the C library can
    pub fn trim() {
        type Trim = unsafe extern "C" fn(usize) -> libc::c_int;
        // SAFETY: a zero-terminated name
        let place = unsafe {
            use libc::{RTLD_DEFAULT, dlsym};
            dlsym(RTLD_DEFAULT, c"malloc_trim".as_ptr())
        };
        // SAFETY: null, or `malloc_trim(3)`, which has this type
        let trim: Option<Trim> = unsafe {
            use std::mem::transmute;
            transmute(place)
        };
        if let Some(trim) = trim {
            // SAFETY: may be called at any time from any thread
            unsafe { trim(0) };
        }
    }

    /// the host name
    pub fn host() -> Result<String, kernel::Error> {
        let mut name = [0u8; 256];
        // SAFETY: the kernel writes at most one byte less than the buffer holds
        kernel::raw::Native::zero(unsafe {
            use libc::gethostname;
            gethostname(name.as_mut_ptr().cast(), name.len() - 1)
        })?;
        let end = name.iter().position(|byte| *byte == 0);
        let text = String::from_utf8_lossy(&name[..end.unwrap_or(name.len())]);
        Ok(text.into_owned())
    }

    /// the effective group ID
    pub fn group() -> libc::gid_t {
        use crate::kernel::sealed::plain::getegid;
        getegid()
    }
}
