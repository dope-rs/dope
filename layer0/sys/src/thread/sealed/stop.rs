use std::{io, sync::atomic};

/// the low half of `WIRE` while nobody listens
const FREE: u64 = u32::MAX as u64;

/// how many have listened, and in the low half the pipe's writer
static WIRE: atomic::AtomicU64 = atomic::AtomicU64::new(FREE);
static HOLDS: atomic::AtomicU32 = atomic::AtomicU32::new(0);

/// the only one that hears a SIGINT or SIGTERM; dropped, it leaves its place to another
pub struct Stop {
    /// ends at the first signal
    pub end: io::PipeReader,
    place: u64,
}

impl Drop for Stop {
    fn drop(&mut self) {
        if turn(self.place, self.place | FREE).is_ok() {
            // SAFETY: the writer that `listen` left here, closed by the one that took it out
            unsafe { libc::close(self.place as libc::c_int) };
        }
    }
}

fn turn(from: u64, to: u64) -> Result<u64, u64> {
    let order = atomic::Ordering::Relaxed;
    WIRE.compare_exchange(from, to, order, order)
}

/// while any hold lives, further stop signals do not exit the process
#[must_use = "a second signal ends the process again when it is dropped"]
pub struct Hold(());

impl Drop for Hold {
    fn drop(&mut self) {
        HOLDS.fetch_sub(1, atomic::Ordering::Relaxed);
    }
}

impl Stop {
    pub fn hold() -> Hold {
        HOLDS.fetch_add(1, atomic::Ordering::Relaxed);
        Hold(())
    }

    pub fn listen() -> io::Result<Self> {
        use libc::{SIGINT, SIGTERM};
        use std::{
            io::pipe,
            os::fd::{AsRawFd as _, IntoRawFd as _},
        };
        let (end, writer) = pipe()?;
        // the word as whoever listened last leaves it
        let last = WIRE.load(atomic::Ordering::Relaxed) | FREE;
        let place = last.wrapping_add(1) | u64::from(writer.as_raw_fd().cast_unsigned());
        if turn(last, place).is_err() {
            use std::io::ErrorKind;
            return Err(ErrorKind::AlreadyExists.into());
        }
        let _ = writer.into_raw_fd();
        let stop = Self { end, place };
        for signal in [SIGTERM, SIGINT] {
            Self::catch(signal)?;
        }
        Ok(stop)
    }

    fn catch(signal: libc::c_int) -> io::Result<()> {
        let handler: extern "C" fn(libc::c_int) = heard;
        // SAFETY: a zeroed action with an empty mask and a handler of signal-safe calls
        let code = unsafe {
            use libc::{SA_RESTART, sigaction, sighandler_t};
            use std::{mem::zeroed, ptr::null_mut};
            let mut action: sigaction = zeroed();
            action.sa_sigaction = handler as sighandler_t;
            action.sa_flags = SA_RESTART;
            sigaction(signal, &action, null_mut())
        };
        if code == 0 {
            Ok(())
        } else {
            use std::io::Error;
            Err(Error::last_os_error())
        }
    }
}

extern "C" fn heard(signal: libc::c_int) {
    let wire = WIRE.fetch_or(FREE, atomic::Ordering::Relaxed) as libc::c_int;
    if wire != -1 {
        // SAFETY: the writer that `listen` left here, closed by the one that took it out
        unsafe { libc::close(wire) };
    } else if HOLDS.load(atomic::Ordering::Relaxed) == 0 {
        use crate::kernel::sealed::plain::_exit;
        _exit(128 + signal);
    }
}
