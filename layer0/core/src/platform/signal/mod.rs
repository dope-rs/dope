mod source;
pub use source::Source;

use std::{cell, mem};

use dope_sys::thread::{
    Thread,
    signal::{self, AcquireFault, ReleaseFault},
};
use o3::mem::slot;

use crate::{Backend, Errno};

#[derive(Debug)]
#[repr(transparent)]
pub struct Receiver(<Backend as Thread>::Receiver);

#[derive(Debug)]
pub enum Error<E> {
    Acquire(Acquire),
    AcquireRelease { acquire: Acquire, release: Release },
    Run(E),
    Release { run: Option<E>, cause: Release },
}

thread_local! {
    static CLAIMED: cell::Cell<bool> = const { cell::Cell::new(false) };
}

/// A native signal policy that could not yet be restored on its owning thread.
#[derive(Debug)]
#[must_use = "the signal policy must be restored before another scope can start"]
pub struct Release {
    pub fault: ReleaseFault,
    receiver: Receiver,
}

impl Release {
    pub fn retry(self) -> Result<(), Self> {
        let mut storage = mem::MaybeUninit::uninit();
        release(slot::raw::Vacant::new(&mut storage).insert(self.receiver))
    }
}

fn release(receiver: slot::Occupied<'_, Receiver>) -> Result<(), Release> {
    match signal::raw::Receiver::restore(&receiver.0) {
        Ok(()) => {
            drop(receiver);
            CLAIMED.with(|claimed| claimed.set(false));
            Ok(())
        }
        Err(fault) => Err(Release {
            fault,
            receiver: receiver.into_inner(),
        }),
    }
}

#[derive(Debug)]
pub enum Acquire {
    Thread,
    Busy,
    MaskBlock(Errno),
    SignalFd(Errno),
    QueueOpen(Errno),
    QueueCloexec(Errno),
    Register(Errno),
    Ignore(Errno),
}

impl Acquire {
    fn from_native(error: AcquireFault) -> Self {
        match error {
            AcquireFault::MaskBlock(error) => Self::MaskBlock(error),
            AcquireFault::SignalFd(error) => Self::SignalFd(error),
            AcquireFault::QueueOpen(error) => Self::QueueOpen(error),
            AcquireFault::QueueCloexec(error) => Self::QueueCloexec(error),
            AcquireFault::Register(error) => Self::Register(error),
            AcquireFault::Ignore(error) => Self::Ignore(error),
        }
    }
}
