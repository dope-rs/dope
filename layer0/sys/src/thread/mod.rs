use o3::proof::range;
use std::{cell, iter, num};

mod sealed;

pub use sealed::stop::{Hold, Stop};

pub mod affinity;

type Stack = range::Fitted<
    num::NonZeroUsize,
    range::Between<{ libc::PTHREAD_STACK_MIN as u64 }, { u64::MAX }>,
>;

pub const STACK: num::NonZeroUsize = Stack::fixed::<{ 8 * 1024 * 1024 }>().get();

thread_local! {
    static WORKER: cell::Cell<Option<Worker>> = const { cell::Cell::new(None) };
}

/// number of a worker within its process
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Worker(pub u32);

impl Worker {
    /// makes this thread the worker
    pub fn begin(self) {
        WORKER.set(Some(self));
    }

    pub fn current() -> Option<Self> {
        WORKER.get()
    }
}

/// which CPUs this thread can use, how to bind it to one, and whether others run beside it
pub trait Thread {
    type Cpus: DoubleEndedIterator<Item = affinity::Cpu> + ExactSizeIterator + iter::FusedIterator;

    fn current() -> Result<Self::Cpus, affinity::Error>;
    fn bind(cpu: affinity::Cpu) -> Result<(), affinity::Error>;

    /// the process has this thread alone, until it starts another; `false` where the system does not say
    fn is_alone() -> bool;
}
