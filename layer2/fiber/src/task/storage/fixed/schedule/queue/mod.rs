use std::{mem, num, pin};

use o3::alloc;

mod proof;
pub(crate) use proof::Proof;

use crate::{
    core::driver::schedule::ready::task::{self, owner, topology},
    task::storage::fixed::schedule::ready,
};

pub use ready::{linked::Queue as Flat, owned::Queue as Owned};

/// Number of tasks still bound to an owner during retirement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Bound(num::NonZero<u64>);

impl Bound {
    pub(in crate::task::storage::fixed::schedule) const fn new(value: num::NonZero<u64>) -> Self {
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
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Wake {
    Ready,
    /// Global ingress is pending classification into owner queues.
    Pending,
    Idle,
}

pub enum Disposition {
    Ready,
    Idle,
    Complete,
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

#[derive(Clone, Copy)]
pub struct Owners<'a, 'd, Source> {
    owned: pin::Pin<&'a Owned<'d, Source>>,
}

impl<'a, 'd, Source> Owners<'a, 'd, Source> {
    pub(super) const fn new(owned: pin::Pin<&'a Owned<'d, Source>>) -> Self {
        Self { owned }
    }

    pub fn register(self, owner: owner::Owner<Source>) -> Result<(), OwnerError<Source>> {
        self.owned.register(owner)
    }

    pub fn try_retire(self, owner: owner::Owner<Source>) -> Result<(), RetireError<Source>> {
        self.owned.try_retire(owner)
    }

    pub fn readiness(self, scope: owner::Scope<Source>) -> Wake {
        self.owned.readiness(scope)
    }
}

/// Queue behavior shared by flat and owner-partitioned schedulers.
pub trait Backend<'d>: Proof {
    type Error: From<task::Error>;
    type Input;
    type Entry;
    type Prepared<'a>
    where
        Self: 'a;
    type Dequeued<'a>
    where
        Self: 'a;

    fn index(dequeued: &Self::Dequeued<'_>) -> ready::Global;
    fn entry(index: ready::Global) -> Self::Entry;
    fn try_prepare<'a>(
        self: pin::Pin<&'a Self>,
        index: ready::Global,
        input: Self::Input,
        parent: task::Parent<'d>,
    ) -> Result<(topology::Edge<'a, 'd, ready::Global>, Self::Prepared<'a>), Self::Error>;
    fn admit<'a>(
        prepared: Self::Prepared<'a>,
        index: ready::Global,
        entry: pin::Pin<&'a Self::Entry>,
    );
    fn commit(dequeued: Self::Dequeued<'_>, entry: pin::Pin<&Self::Entry>, next: Disposition);
    fn detach(self: pin::Pin<&Self>, index: ready::Global, entry: pin::Pin<&Self::Entry>);
}

const _: () = assert!(mem::size_of::<Bound>() == mem::size_of::<num::NonZero<u64>>());
const _: () = assert!(mem::size_of::<Option<Bound>>() == mem::size_of::<Bound>());
const _: () = assert!(mem::size_of::<PrepareError>() == 2 * mem::size_of::<alloc::Error>());
const _: () = assert!(mem::align_of::<PrepareError>() == mem::align_of::<alloc::Error>());
const _: () = assert!(mem::size_of::<Error<()>>() == 4 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<OwnerError<()>>() == 3 * mem::size_of::<usize>());
const _: () = assert!(mem::size_of::<RetireError<()>>() == 4 * mem::size_of::<usize>());
const _: () = assert!(
    mem::size_of::<Result<Owned<'static, ()>, PrepareError>>()
        == mem::size_of::<Owned<'static, ()>>()
);
