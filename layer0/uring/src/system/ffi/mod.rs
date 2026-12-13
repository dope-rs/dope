mod thread;
mod timer;

pub(crate) use timer::Timer;

use std::{iter, mem, os::fd, ptr};

use dope_sys::{
    Errno, kernel,
    thread::{
        Thread, affinity,
        signal::{self, Acquire},
    },
};
use linux_raw_sys::general;
use o3::{base::marker::ThreadBound, depot::array, mem::slot};

use crate::Backend;

pub(crate) fn has_crc32() -> bool {
    // SAFETY: AArch64 AT_HWCAP is immutable loader data; HWCAP_CRC32 is bit 7.
    (unsafe { libc::getauxval(libc::AT_HWCAP) } & (1 << 7)) != 0
}

type Word = general::__kernel_ulong_t;
const WIDTH: usize = Word::BITS as usize;
const WORDS: usize = size_of::<libc::cpu_set_t>() / size_of::<Word>();
const ACTIVE: usize = libc::CPU_SETSIZE as usize / WIDTH;
type Mask = [Word; WORDS];

const _: () = {
    assert!(size_of::<Mask>() == size_of::<libc::cpu_set_t>());
    assert!(align_of::<Mask>() == align_of::<libc::cpu_set_t>());
    assert!(ACTIVE * WIDTH == libc::CPU_SETSIZE as usize);
    assert!(ACTIVE * WIDTH <= u16::MAX as usize);
};

pub struct Cpus {
    mask: Mask,
    first: array::Index<WORDS>,
    last: array::Index<WORDS>,
    remaining: u16,
}

impl Cpus {
    fn pop<const BACK: bool>(
        cursor: &mut array::Index<WORDS>,
        mask: &mut Mask,
        left: &mut u16,
    ) -> Option<affinity::raw::Cpu> {
        if *left == 0 {
            return None;
        }
        let mut word = cursor.get_mut(mask);
        if *word == 0 {
            let mut index = cursor.index();
            *cursor = loop {
                index = index.wrapping_add_signed(if BACK { -1 } else { 1 });
                let slot = array::Index::new(index)?;
                word = slot.get_mut(mask);
                if *word != 0 {
                    break slot;
                }
            };
        }
        let bit = if BACK {
            Word::BITS - 1 - word.leading_zeros()
        } else {
            word.trailing_zeros()
        };
        *word ^= 1 << bit;
        *left -= 1;
        let cpu = cursor.index() * WIDTH + bit as usize;
        Some(unsafe { affinity::raw::Cpu::new(cpu as u16) })
    }
}

impl Iterator for Cpus {
    type Item = affinity::raw::Cpu;

    fn next(&mut self) -> Option<Self::Item> {
        Self::pop::<false>(&mut self.first, &mut self.mask, &mut self.remaining)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = usize::from(self.remaining);
        (len, Some(len))
    }
}

impl DoubleEndedIterator for Cpus {
    fn next_back(&mut self) -> Option<Self::Item> {
        Self::pop::<true>(&mut self.last, &mut self.mask, &mut self.remaining)
    }
}

impl ExactSizeIterator for Cpus {}
impl iter::FusedIterator for Cpus {}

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
