use std::{cell, marker, mem, os::fd};

use dope_sys::thread::{
    Thread,
    signal::{self, Signal},
};
use o3::{base::marker::ThreadBound, mem::slot};

use crate::{
    Backend, Errno,
    platform::signal::{Acquire, CLAIMED, Error, Receiver, release},
};

type State<'process> = (
    signal::Source<'process, <Backend as Thread>::Receiver>,
    marker::PhantomData<(cell::Cell<&'process ()>, ThreadBound)>,
);

/// Linear process-lifetime view of the termination signal receiver.
#[must_use]
pub struct Source<'process> {
    read: State<'process>,
}

impl Signal for Source<'_> {
    type Error = Errno;

    fn wait(&self) -> Result<(), Self::Error> {
        self.read.0.wait()
    }
}

impl Source<'_> {
    /// Enter only on the original thread during single-threaded startup.
    /// Keep SIGTERM/SIGINT policy unchanged; existing thread masks are not updated.
    /// Start and join all workers inside `run` before restoring the policy.
    pub fn scope<R, E>(
        run: impl for<'process> FnOnce(Source<'process>) -> Result<R, E>,
    ) -> Result<R, Error<E>> {
        if !<Backend as Thread>::is_main() {
            return Err(Error::Acquire(Acquire::Thread));
        }
        if CLAIMED.with(|claimed| claimed.replace(true)) {
            return Err(Error::Acquire(Acquire::Busy));
        }
        let mut storage = mem::MaybeUninit::uninit();
        let retained = slot::raw::Vacant::new(&mut storage);
        // SAFETY: this claim excludes every other signal scope until successful
        // restoration. The receiver stays on this thread through release.
        let receiver =
            match unsafe { <<Backend as Thread>::Receiver as signal::raw::Receiver>::try_new() } {
                Ok(receiver) => retained.insert(Receiver(receiver)),
                Err(signal::raw::Acquire::Failed(error)) => {
                    CLAIMED.with(|claimed| claimed.set(false));
                    return Err(Error::Acquire(Acquire::from_native(error)));
                }
                Err(signal::raw::Acquire::Retained { cause, receiver }) => {
                    let acquire = Acquire::from_native(cause);
                    return Err(match release(retained.insert(Receiver(receiver))) {
                        Ok(()) => Error::Acquire(acquire),
                        Err(release) => Error::AcquireRelease { acquire, release },
                    });
                }
            };
        let source = Source {
            read: (
                signal::raw::Receiver::source(&receiver.0),
                marker::PhantomData,
            ),
        };
        let outcome = run(source);
        match release(receiver) {
            Ok(()) => outcome.map_err(Error::Run),
            Err(cause) => Err(Error::Release {
                run: outcome.err(),
                cause,
            }),
        }
    }
}

impl fd::AsFd for Source<'_> {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.read.0.as_fd()
    }
}

const _: () = {
    assert!(mem::size_of::<Source<'static>>() == mem::size_of::<fd::BorrowedFd<'static>>());
    assert!(mem::align_of::<Source<'static>>() == mem::align_of::<fd::BorrowedFd<'static>>());
    assert!(
        mem::size_of::<Option<Source<'static>>>()
            == mem::size_of::<Option<fd::BorrowedFd<'static>>>()
    );
};
