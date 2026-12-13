use dope_core::{Backend, Errno};
use o3::base::marker::ThreadBound;

pub trait Native {
    fn try_exhaust(resource: u8) -> Result<(), Errno>;
    fn euid() -> libc::uid_t;
    fn close_bad() -> libc::c_int;
    fn access_empty() -> libc::c_int;
}

impl Native for Backend {
    fn try_exhaust(resource: u8) -> Result<(), Errno> {
        try_set(resource, &ZERO)
    }

    fn euid() -> libc::uid_t {
        unsafe { libc::geteuid() }
    }

    fn close_bad() -> libc::c_int {
        unsafe { libc::close(-1) }
    }

    fn access_empty() -> libc::c_int {
        unsafe { libc::access(c"".as_ptr(), libc::F_OK) }
    }
}

const ZERO: libc::rlimit = libc::rlimit {
    rlim_cur: 0,
    rlim_max: 0,
};

pub(in crate::harness) fn try_get_size() -> Result<libc::rlimit, Errno> {
    let mut limit = ZERO;
    super::try_zero(unsafe { libc::getrlimit(libc::RLIMIT_FSIZE, &mut limit) })?;
    Ok(limit)
}

pub(in crate::harness) fn try_set(resource: u8, limit: &libc::rlimit) -> Result<(), Errno> {
    super::try_zero(unsafe { libc::setrlimit(resource.into(), limit) })
}

pub(in crate::harness) struct Handler {
    previous: libc::sighandler_t,
    _thread: ThreadBound,
}

impl Handler {
    pub(in crate::harness) fn try_ignore() -> Result<Self, Errno> {
        Ok(Self {
            previous: Self::try_swap(libc::SIG_IGN)?,
            _thread: ThreadBound::NEW,
        })
    }

    pub(in crate::harness) fn try_restore(self) -> Result<(), Errno> {
        Self::try_swap(self.previous)?;
        Ok(())
    }

    fn try_swap(handler: libc::sighandler_t) -> Result<libc::sighandler_t, Errno> {
        match unsafe { libc::signal(libc::SIGXFSZ, handler) } {
            libc::SIG_ERR => Err(super::errno()),
            previous => Ok(previous),
        }
    }
}
