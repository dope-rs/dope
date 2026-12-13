use std::{cell, fmt, marker, mem, os::fd};

use o3::{base::marker::ThreadBound, mem::slot};

use crate::thread::Thread;

thread_local! {
    static CLAIMED: cell::Cell<bool> = const { cell::Cell::new(false) };
}

#[derive(Debug)]
pub enum Rejected<'a, R> {
    Failed(Acquire),
    Retained {
        cause: Acquire,
        receiver: slot::Occupied<'a, R>,
    },
}

impl<R> From<Acquire> for Rejected<'_, R> {
    fn from(cause: Acquire) -> Self {
        Self::Failed(cause)
    }
}

pub struct Claim<R>(ThreadBound, marker::PhantomData<fn(R) -> R>);

pub trait Receiver: fmt::Debug + fd::AsFd + Sized {
    fn is_main() -> bool;

    fn try_new(
        claim: Claim<Self>,
        vacant: slot::Vacant<'_, Self>,
    ) -> Result<slot::Occupied<'_, Self>, Rejected<'_, Self>>;
    fn try_wait<B: Thread<Receiver = Self>>(source: &Source<'_, B>) -> Result<(), crate::Errno>;
    fn restore(&self) -> Result<(), ReleaseFault>;
}

fn acquire<R: Receiver>(
    vacant: slot::Vacant<'_, R>,
) -> Result<slot::Occupied<'_, R>, Rejected<'_, R>> {
    if !R::is_main() {
        return Err(Acquire::Thread.into());
    }
    if CLAIMED.replace(true) {
        return Err(Acquire::Busy.into());
    }
    let acquired = R::try_new(Claim(ThreadBound::NEW, marker::PhantomData), vacant);
    if matches!(acquired, Err(Rejected::Failed(_))) {
        CLAIMED.set(false);
    }
    acquired
}

/// A process-scoped borrow of the selected native signal receiver.
#[must_use]
#[repr(transparent)]
pub struct Source<'a, B> {
    fd: fd::BorrowedFd<'a>,
    owner: marker::PhantomData<(cell::Cell<&'a ()>, ThreadBound, B)>,
}

impl<B: Thread> Source<'_, B> {
    /// Start and join workers inside `run` before restoring the original signal policy.
    pub fn scope<R, E>(
        run: impl for<'process> FnOnce(Source<'process, B>) -> Result<R, E>,
    ) -> Result<R, Error<B, E>> {
        use fd::AsFd as _;

        let mut storage = mem::MaybeUninit::uninit();
        let receiver = match acquire::<B::Receiver>(slot::Vacant::new(&mut storage)) {
            Ok(receiver) => receiver,
            Err(Rejected::Failed(error)) => return Err(Error::Acquire(error)),
            Err(Rejected::Retained {
                cause: acquire,
                receiver,
            }) => {
                return Err(match Release::<B>::finish(receiver) {
                    Ok(()) => Error::Acquire(acquire),
                    Err(release) => Error::AcquireRelease { acquire, release },
                });
            }
        };
        let outcome = run(Source {
            fd: receiver.as_fd(),
            owner: marker::PhantomData,
        });
        match Release::<B>::finish(receiver) {
            Ok(()) => outcome.map_err(Error::Run),
            Err(cause) => Err(Error::Release {
                run: outcome.err(),
                cause,
            }),
        }
    }

    /// Consume a pending signal while retaining sole authority over this descriptor.
    pub fn wait(&self) -> Result<(), crate::Errno> {
        loop {
            match <B::Receiver as Receiver>::try_wait(self) {
                Err(error) if error.is_intr() => continue,
                result => return result,
            }
        }
    }
}

impl<B> fd::AsFd for Source<'_, B> {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.fd
    }
}

#[derive(Debug)]
pub enum Error<B: Thread, E> {
    Acquire(Acquire),
    AcquireRelease {
        acquire: Acquire,
        release: Release<B>,
    },
    Run(E),
    Release {
        run: Option<E>,
        cause: Release<B>,
    },
}

#[derive(Debug)]
pub enum Acquire {
    Thread,
    Busy,
    MaskBlock(crate::Errno),
    SignalFd(crate::Errno),
    QueueOpen(crate::Errno),
    QueueCloexec(crate::Errno),
    Register(crate::Errno),
    Ignore(crate::Errno),
}

const _: () = {
    assert!(mem::size_of::<Source<'_, ()>>() == mem::size_of::<fd::BorrowedFd<'_>>());
    assert!(mem::align_of::<Source<'_, ()>>() == mem::align_of::<fd::BorrowedFd<'_>>());
    assert!(
        mem::size_of::<Option<Source<'_, ()>>>() == mem::size_of::<Option<fd::BorrowedFd<'_>>>()
    );
    assert!(mem::size_of::<Acquire>() == 8);
    assert!(mem::align_of::<Acquire>() == mem::align_of::<crate::Errno>());
    assert!(mem::size_of::<Result<(), Acquire>>() == 8);
};

/// Exact failure to restore the policy retained by a signal receiver.
#[derive(Debug)]
pub enum ReleaseFault {
    Mask(crate::Errno),
    Disposition(crate::Errno),
}

#[derive(Debug)]
#[must_use = "the signal policy must be restored before another scope can start"]
pub struct Release<B: Thread> {
    pub fault: ReleaseFault,
    receiver: B::Receiver,
    _thread: ThreadBound,
}

impl<B: Thread> Release<B> {
    pub fn retry(self) -> Result<(), Self> {
        let mut storage = mem::MaybeUninit::uninit();
        Self::finish(slot::Vacant::new(&mut storage).insert(self.receiver))
    }

    fn finish(receiver: slot::Occupied<'_, B::Receiver>) -> Result<(), Self> {
        match Receiver::restore(&*receiver) {
            Ok(()) => {
                drop(receiver);
                CLAIMED.set(false);
                Ok(())
            }
            Err(fault) => Err(Self {
                fault,
                receiver: receiver.into_inner(),
                _thread: ThreadBound::NEW,
            }),
        }
    }
}
