use std::{io, sync::atomic};

static WIRE: atomic::AtomicI32 = atomic::AtomicI32::new(-1);
static HOLDS: atomic::AtomicU32 = atomic::AtomicU32::new(0);

/// the first SIGINT or SIGTERM closes the stop pipe's writer
pub enum Stop {}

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

    pub fn listen() -> io::Result<io::PipeReader> {
        use std::{
            io::pipe,
            os::fd::{AsRawFd as _, IntoRawFd as _},
        };
        let (reader, writer) = pipe()?;
        let raw = writer.as_raw_fd();
        let free = WIRE.compare_exchange(
            -1,
            raw,
            atomic::Ordering::Relaxed,
            atomic::Ordering::Relaxed,
        );
        if free.is_err() {
            use std::io::ErrorKind;
            return Err(ErrorKind::AlreadyExists.into());
        }
        let _ = writer.into_raw_fd();
        use libc::{SIGINT, SIGTERM};
        for signal in [SIGTERM, SIGINT] {
            Self::catch(signal)?;
        }
        Ok(reader)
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
    let wire = WIRE.swap(-1, atomic::Ordering::Relaxed);
    if wire != -1 {
        // SAFETY: the descriptor that `listen` left here, closed by the one swap that took it out
        unsafe {
            use libc::close;
            close(wire)
        };
    } else if HOLDS.load(atomic::Ordering::Relaxed) == 0 {
        use crate::kernel::sealed::plain::_exit;
        _exit(128 + signal);
    }
}
