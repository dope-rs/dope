mod thread;
mod timer;

pub(crate) use timer::Timer;

use std::{mem, os::fd, ptr};

use dope_sys::{
    Errno, kernel,
    thread::{
        Thread,
        signal::{self, Acquire},
    },
};
use linux_raw_sys::general;
use o3::{base::marker::ThreadBound, mem::slot};

use crate::Backend;

pub(crate) fn has_crc32() -> bool {
    // SAFETY: AArch64 AT_HWCAP is immutable loader data; HWCAP_CRC32 is bit 7.
    (unsafe { libc::getauxval(libc::AT_HWCAP) } & (1 << 7)) != 0
}

type SavedMask = mem::MaybeUninit<[u8; general::_NSIG.div_ceil(u8::BITS) as usize]>;

#[derive(Debug)]
pub struct Receiver {
    fd: fd::OwnedFd,
    previous: SavedMask,
    _thread: ThreadBound,
}

impl fd::AsFd for Receiver {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.fd.as_fd()
    }
}

const _: () = {
    assert!(size_of::<SavedMask>() <= size_of::<libc::sigset_t>());
    assert!(size_of::<Option<Receiver>>() == size_of::<Receiver>());
};

impl signal::Receiver for Receiver {
    fn is_main() -> bool {
        // SAFETY: both calls query native identity without borrowing caller storage.
        unsafe { libc::syscall(libc::SYS_gettid) == libc::getpid() as libc::c_long }
    }

    fn try_new(
        _: signal::Claim<Self>,
        vacant: slot::Vacant<'_, Self>,
    ) -> Result<slot::Occupied<'_, Self>, signal::Rejected<'_, Self>> {
        let mut mask = mem::MaybeUninit::<libc::sigset_t>::uninit();
        // SAFETY: libc initializes this set in place; both signals are valid.
        // signalfd transfers an fd or sets errno. Only native code reads the opaque mask.
        let fd = unsafe {
            libc::sigemptyset(mask.as_mut_ptr());
            libc::sigaddset(mask.as_mut_ptr(), libc::SIGTERM);
            libc::sigaddset(mask.as_mut_ptr(), libc::SIGINT);
            let raw = libc::signalfd(-1, mask.as_ptr(), libc::SFD_CLOEXEC | libc::SFD_NONBLOCK);
            kernel::raw::Status::try_owned::<Backend, Errno>(raw).map_err(Acquire::SignalFd)?
        };
        let mut previous = mem::MaybeUninit::<libc::sigset_t>::uninit();
        // SAFETY: libc gets a full output object. Its kernel mask occupies the
        // leading bytes in native word order; SavedMask has byte alignment.
        let previous = unsafe {
            let code = libc::pthread_sigmask(libc::SIG_BLOCK, mask.as_ptr(), previous.as_mut_ptr());
            kernel::raw::Status::new(code)
                .try_direct()
                .map_err(Acquire::MaskBlock)?;
            previous.as_ptr().cast::<SavedMask>().read()
        };
        Ok(vacant.insert(Self {
            fd,
            previous,
            _thread: ThreadBound::NEW,
        }))
    }

    fn try_wait<B: Thread<Receiver = Self>>(source: &signal::Source<'_, B>) -> Result<(), Errno> {
        use std::os::fd::{AsFd as _, AsRawFd as _};

        let mut info = mem::MaybeUninit::<libc::signalfd_siginfo>::uninit();
        const SIZE: libc::c_int = mem::size_of::<libc::signalfd_siginfo>() as libc::c_int;
        // SAFETY: the borrowed signalfd supplies one complete writable record or sets errno.
        unsafe {
            let len = libc::read(
                source.as_fd().as_raw_fd(),
                info.as_mut_ptr().cast(),
                SIZE as usize,
            );
            kernel::raw::Status::from_count(len).try_exact::<SIZE, Backend, Errno>()
        }
    }

    fn restore(&self) -> Result<(), signal::ReleaseFault> {
        let mut previous = mem::MaybeUninit::<libc::sigset_t>::zeroed();
        // SAFETY: the saved kernel bytes fit this native object. libc receives
        // its full extent, including initialized space beyond the kernel mask.
        unsafe {
            previous
                .as_mut_ptr()
                .cast::<SavedMask>()
                .write(self.previous);
            let code = libc::pthread_sigmask(libc::SIG_SETMASK, previous.as_ptr(), ptr::null_mut());
            kernel::raw::Status::new(code).try_direct()
        }
        .map_err(signal::ReleaseFault::Mask)
    }
}
