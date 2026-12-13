use crate::harness::scenario::process::Entry;
use dope_core::{Backend, Errno, dope_sys::kernel::errno::Source as _};
use std::os::fd::{OwnedFd, RawFd};

pub(super) mod action;
pub(super) mod native;
pub(super) mod request;

unsafe extern "C" {
    pub(super) safe fn dup(fd: RawFd) -> Option<OwnedFd>;
}

pub(super) fn on_exit<E: Entry>() -> Result<(), libc::c_int> {
    match unsafe { libc::atexit(E::run) } {
        0 => Ok(()),
        code => Err(code),
    }
}

fn try_zero(status: libc::c_int) -> Result<(), Errno> {
    if status == 0 {
        return Ok(());
    }
    Err(errno())
}

pub(super) fn errno() -> Errno {
    let Ok(Some(cause)) = Backend::try_get() else {
        unreachable!("errno");
    };
    cause
}

pub(super) fn try_send(signal: libc::c_int) -> Result<(), Errno> {
    try_zero(unsafe { libc::kill(libc::getpid(), signal) })
}

pub(super) fn terminate() -> ! {
    // SAFETY: SIGKILL targets this watchdog thread and terminates its process;
    // _exit is the fallback if raising the signal fails.
    unsafe {
        libc::raise(libc::SIGKILL);
        libc::_exit(1)
    }
}
