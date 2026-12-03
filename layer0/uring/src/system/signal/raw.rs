use std::{mem, os::fd, ptr};

use dope_sys::{
    Errno, kernel,
    thread::signal::{self, AcquireFault as Acquire},
};
use o3::base::marker::ThreadBound;

use crate::Backend;

#[derive(Debug)]
pub struct Receiver {
    fd: fd::OwnedFd,
    previous: mem::MaybeUninit<libc::sigset_t>,
    _thread: ThreadBound,
}

impl Receiver {
    fn mask() -> libc::sigset_t {
        let mut mask = mem::MaybeUninit::<libc::sigset_t>::zeroed();
        // SAFETY: mask names writable signal-set storage; sigemptyset succeeds for a nonnull set.
        unsafe { libc::sigemptyset(mask.as_mut_ptr()) };
        // SAFETY: sigemptyset established an empty native set and SIGTERM is valid.
        unsafe { libc::sigaddset(mask.as_mut_ptr(), libc::SIGTERM) };
        // SAFETY: SIGINT is valid and mask remains initialized.
        unsafe { libc::sigaddset(mask.as_mut_ptr(), libc::SIGINT) };
        // SAFETY: zeroed initialized the full Rust representation; the calls preserve it.
        unsafe { mask.assume_init() }
    }
}

impl fd::AsFd for Receiver {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

const _: () = {
    assert!(mem::size_of::<Option<Receiver>>() == mem::size_of::<Receiver>());
};

impl signal::raw::Receiver for Receiver {
    unsafe fn try_new() -> Result<Self, signal::raw::Acquire<Self>> {
        use std::os::fd::OwnedFd;

        use dope_sys::io::fd;
        let mask = Self::mask();
        // SAFETY: mask contains the termination signals and -1 requests a new descriptor.
        let raw = unsafe { libc::signalfd(-1, &mask, libc::SFD_CLOEXEC | libc::SFD_NONBLOCK) };
        // SAFETY: signalfd returns a fresh descriptor or -1 with unchanged errno.
        let fd = unsafe { <OwnedFd as fd::raw::Adopt>::try_adopt::<Backend, Errno>(raw) }
            .map_err(Acquire::SignalFd)?;
        let mut previous = mem::MaybeUninit::<libc::sigset_t>::uninit();
        // SAFETY: mask is initialized and previous is writable for one set.
        // Blocking last leaves the original mask unchanged on every acquisition failure.
        let result =
            unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &mask, previous.as_mut_ptr()) };
        // SAFETY: pthread_sigmask returns zero or a positive error code.
        unsafe { kernel::raw::Status::new(result).try_pthread() }.map_err(Acquire::MaskBlock)?;
        Ok(Self {
            fd,
            previous,
            _thread: ThreadBound::NEW,
        })
    }

    fn wait(source: &signal::Source<'_, Self>) -> Result<(), Errno> {
        use std::os::fd::{AsFd as _, AsRawFd as _};

        let mut info = mem::MaybeUninit::<libc::signalfd_siginfo>::uninit();
        loop {
            // SAFETY: source borrows a live termination receiver and info is writable.
            let len = unsafe {
                libc::read(
                    source.as_fd().as_raw_fd(),
                    info.as_mut_ptr().cast(),
                    mem::size_of::<libc::signalfd_siginfo>(),
                )
            };
            // SAFETY: read just returned on this thread; `ssize_t` and `c_long`
            // are the same native signed word, pinned by `Backend::status`, and one
            // signalfd read fills exactly the retained siginfo ABI.
            const SIZE: libc::c_int = mem::size_of::<libc::signalfd_siginfo>() as libc::c_int;
            let status = unsafe { Backend::status(len as libc::c_long) };
            // SAFETY: one signalfd read of the retained siginfo returns exactly SIZE or -1.
            let exact = unsafe { status.admit_exact::<SIZE>() };
            // SAFETY: the read above just returned on this thread.
            match unsafe { exact.try_admit::<Backend, Errno>() } {
                Ok(()) => return Ok(()),
                Err(fault) if fault.is_intr() => continue,
                Err(fault) => return Err(fault),
            }
        }
    }

    fn restore(&self) -> Result<(), signal::ReleaseFault> {
        // SAFETY: acquisition stored this thread's native mask for pointer-only reuse.
        // ThreadBound preserves its thread and the caller retains exclusive signal ownership.
        let result = unsafe {
            libc::pthread_sigmask(libc::SIG_SETMASK, self.previous.as_ptr(), ptr::null_mut())
        };
        // SAFETY: pthread_sigmask returns zero or a positive error code.
        unsafe { kernel::raw::Status::new(result).try_pthread() }
            .map_err(signal::ReleaseFault::Mask)
    }
}
