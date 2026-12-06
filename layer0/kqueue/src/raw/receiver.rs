use std::{mem, os::fd, ptr};

use dope_sys::{
    Errno,
    io::reactor,
    kernel,
    thread::{
        Thread,
        signal::{self, Acquire},
    },
};

use o3::mem::slot;

use crate::Backend;

#[derive(Debug)]
pub struct Receiver {
    queue: crate::raw::Queue,
    terminate: mem::MaybeUninit<libc::sigaction>,
    interrupt: Option<mem::MaybeUninit<libc::sigaction>>,
}

impl Receiver {
    fn register(queue: &crate::raw::Queue) -> Result<(), Acquire> {
        let term = libc::kevent {
            ident: libc::SIGTERM as libc::uintptr_t,
            filter: libc::EVFILT_SIGNAL,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: 0,
            data: 0,
            udata: ptr::null_mut(),
        };
        let intr = libc::kevent {
            ident: libc::SIGINT as libc::uintptr_t,
            ..term
        };
        queue.submit(&[term, intr]).map_err(Acquire::Register)
    }

    fn ignore(
        signal: libc::c_int,
        action: &libc::sigaction,
        previous: &mut mem::MaybeUninit<libc::sigaction>,
    ) -> Result<(), Acquire> {
        // SAFETY: action is initialized and the output belongs to this receiver.
        unsafe {
            kernel::raw::Status::new(libc::sigaction(signal, action, previous.as_mut_ptr()))
                .try_zero::<Backend, Errno>()
        }
        .map_err(Acquire::Ignore)
    }

    fn restore(
        signal: libc::c_int,
        previous: &mem::MaybeUninit<libc::sigaction>,
    ) -> Result<(), Errno> {
        // SAFETY: `previous` was initialized by a successful `ignore` call.
        unsafe {
            kernel::raw::Status::new(libc::sigaction(signal, previous.as_ptr(), ptr::null_mut()))
                .try_zero::<Backend, Errno>()
        }
    }
}

impl fd::AsFd for Receiver {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.queue.as_fd()
    }
}

// SAFETY: pthread_main_np identifies the original thread. A failed second
// sigaction retains the receiver and the first signal's previous disposition.
unsafe impl signal::raw::Receiver for Receiver {
    fn is_main() -> bool {
        // SAFETY: pthread_main_np only queries the caller's native thread.
        unsafe { libc::pthread_main_np() != 0 }
    }

    unsafe fn try_new(
        vacant: slot::raw::Vacant<'_, Self>,
    ) -> Result<slot::Occupied<'_, Self>, signal::raw::Rejected<'_, Self>> {
        let queue = crate::raw::Queue::new().map_err(|error| match error {
            reactor::Create::Open(error) => Acquire::QueueOpen(error),
            reactor::Create::Cloexec(error) => Acquire::QueueCloexec(error),
        })?;
        Self::register(&queue)?;
        let mut receiver = vacant.insert(Self {
            queue,
            terminate: mem::MaybeUninit::uninit(),
            interrupt: None,
        });
        let mut action = libc::sigaction {
            sa_sigaction: libc::SIG_IGN,
            sa_flags: 0,
            sa_mask: 0,
        };
        // SAFETY: both registrations borrow this same initialized empty mask.
        unsafe { libc::sigemptyset(&mut action.sa_mask) };
        Self::ignore(libc::SIGTERM, &action, &mut receiver.get_mut().terminate)?;
        let previous = receiver
            .get_mut()
            .interrupt
            .insert(mem::MaybeUninit::uninit());
        match Self::ignore(libc::SIGINT, &action, previous) {
            Ok(()) => Ok(receiver),
            Err(cause) => {
                receiver.get_mut().interrupt = None;
                Err(signal::raw::Rejected::Retained { cause, receiver })
            }
        }
    }

    fn restore(&self) -> Result<(), signal::ReleaseFault> {
        // SAFETY: successful acquisition initialized previous while retaining
        // exclusive process signal authority; failure keeps this owner intact.
        if let Some(previous) = &self.interrupt {
            Self::restore(libc::SIGINT, previous).map_err(signal::ReleaseFault::Disposition)?;
        }
        Self::restore(libc::SIGTERM, &self.terminate).map_err(signal::ReleaseFault::Disposition)
    }

    /// A blocking termination queue and one output slot guarantee one completed event.
    fn try_wait<B: Thread<Receiver = Self>>(source: &signal::Source<'_, B>) -> Result<(), Errno> {
        use std::os::fd::AsFd as _;

        let mut event = [mem::MaybeUninit::<libc::kevent>::uninit()];
        crate::raw::Queue::wait(source.as_fd(), &[], &mut event, 1, None)?;
        Ok(())
    }
}
