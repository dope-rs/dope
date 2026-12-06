use std::{mem, num};

use o3::{alloc, depot::arena::slab};

use crate::{
    driver::schedule::ready::task::{self, owner},
    executor::task::storage::fixed::schedule::ready,
};

use ready::owned::Queue;

/// Number of tasks still bound to an owner during retirement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Bound(num::NonZero<u64>);

impl Bound {
    pub(in crate::executor::task::storage::fixed::schedule) const fn new(
        value: num::NonZero<u64>,
    ) -> Self {
        Self(value)
    }

    pub const fn nonzero(self) -> num::NonZero<u64> {
        self.0
    }
}

#[repr(u8)]
#[derive(Debug)]
pub enum PrepareError {
    Routes(alloc::Error),
    Queue(alloc::Error),
}

pub enum Error<Source> {
    Task(task::Error),
    Owner(OwnerError<Source>),
    IdentityExhausted,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Wake {
    Ready,
    /// Global ingress is pending classification into owner queues.
    Pending,
    Idle,
}

pub enum OwnerError<Source> {
    Foreign {
        owner: owner::Owner<Source>,
    },
    Stale {
        owner: owner::Owner<Source>,
        current: Option<owner::Generation>,
    },
}

pub enum RetireError<Source> {
    Foreign {
        owner: owner::Owner<Source>,
    },
    Stale {
        owner: owner::Owner<Source>,
        current: Option<owner::Generation>,
    },
    Busy {
        owner: owner::Owner<Source>,
        tasks: Bound,
    },
}

/// Exact unadmitted reason for one owner registration, without the identity payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OwnerCause {
    Foreign,
    Stale,
}

/// Exact reason one owner lane could not be retired, without the identity payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetireCause {
    Foreign,
    Stale,
    Busy { tasks: Bound },
}

impl<Source> OwnerError<Source> {
    pub const fn cause(&self) -> OwnerCause {
        match self {
            Self::Foreign { .. } => OwnerCause::Foreign,
            Self::Stale { .. } => OwnerCause::Stale,
        }
    }
}

impl<Source> RetireError<Source> {
    pub const fn cause(&self) -> RetireCause {
        match self {
            Self::Foreign { .. } => RetireCause::Foreign,
            Self::Stale { .. } => RetireCause::Stale,
            Self::Busy { tasks, .. } => RetireCause::Busy { tasks: *tasks },
        }
    }
}

impl<Source> From<slab::Vacancy> for Error<Source> {
    fn from(cause: slab::Vacancy) -> Self {
        match cause {
            slab::Vacancy::Full => Self::Task(task::Error::Capacity {
                requested: num::NonZero::<usize>::MIN,
                available: 0,
            }),
            slab::Vacancy::IdentityExhausted => Self::IdentityExhausted,
        }
    }
}

impl<Source> From<task::Error> for Error<Source> {
    fn from(error: task::Error) -> Self {
        Self::Task(error)
    }
}

impl<Source> From<OwnerError<Source>> for RetireError<Source> {
    fn from(error: OwnerError<Source>) -> Self {
        match error {
            OwnerError::Foreign { owner } => Self::Foreign { owner },
            OwnerError::Stale { owner, current } => Self::Stale { owner, current },
        }
    }
}

const _: () = assert!(mem::size_of::<Bound>() == mem::size_of::<num::NonZero<u64>>());
const _: () = assert!(mem::size_of::<Option<Bound>>() == mem::size_of::<Bound>());
const _: () = assert!(mem::size_of::<PrepareError>() == 2 * mem::size_of::<alloc::Error>());
const _: () = assert!(mem::align_of::<PrepareError>() == mem::align_of::<alloc::Error>());
const _: () = assert!(mem::size_of::<Error<()>>() == 4 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<OwnerError<()>>() == 3 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<RetireError<()>>() == 4 * mem::size_of::<usize>());
const _: () = assert!(
    mem::size_of::<Result<Queue<'static, ()>, PrepareError>>()
        == mem::size_of::<Queue<'static, ()>>()
);
