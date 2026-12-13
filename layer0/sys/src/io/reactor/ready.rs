use std::time;

use crate::{
    Errno,
    table::change::{Filter, Index},
};

/// Readiness failures classified at the syscall or timeout validation boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause {
    Timeout(time::Duration),
    Wait(Errno),
    Changes(Errno),
}

/// Exact readiness failure constructors retaining the caller's typed domains.
pub trait Failure: Copy + From<Cause> + From<Index<Self::Index>> {
    type Index: Copy + Eq;
    type Missing: Copy + Eq;
    type Operation: Copy;

    fn revoke(fd: usize, filter: Filter, errno: Errno) -> Self;
    fn missing(op: Self::Operation, cause: Self::Missing) -> Self;
    fn system(op: Self::Operation, errno: Errno) -> Self;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    Retired,
    Queue(Cause),
    Backing(Index<u32>),
    Revoke {
        descriptor: usize,
        filter: Filter,
        errno: Errno,
    },
    Missing(Errno),
    System(Errno),
}

impl From<Cause> for Fault {
    fn from(cause: Cause) -> Self {
        Self::Queue(cause)
    }
}

impl From<Index<u32>> for Fault {
    fn from(index: Index<u32>) -> Self {
        Self::Backing(index)
    }
}

impl Failure for Fault {
    type Index = u32;
    type Missing = Errno;
    type Operation = ();

    fn revoke(fd: usize, filter: Filter, errno: Errno) -> Self {
        Self::Revoke {
            descriptor: fd,
            filter,
            errno,
        }
    }

    fn missing((): (), cause: Errno) -> Self {
        Self::Missing(cause)
    }
    fn system((): (), errno: Errno) -> Self {
        Self::System(errno)
    }
}
