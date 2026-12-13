use std::{mem, num};

use o3::{
    alloc,
    base::num::Epoch,
    depot::{
        arena::slab,
        queue::{links, round},
    },
};

use crate::{
    driver::schedule::ready::node::{self, owner},
    task::storage::fixed::schedule::{Ingress, Pool, entry::Node, ready::owned},
};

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

impl From<round::Allocation> for PrepareError {
    fn from(error: round::Allocation) -> Self {
        match error {
            round::Allocation::Slots(error) => Self::Routes(error),
            round::Allocation::Owners(error) => Self::Queue(error),
        }
    }
}

pub enum Error<Source> {
    Task(node::Error),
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

type Peek<'a, 'd, F, T, S> = round::Peek<'a, Node<'d, F, T>, Epoch, owned::Owner<S>, Ingress<'d>>;

impl Wake {
    pub(super) fn lane<S>(scope: &owner::Scope<S>) -> Option<links::Index> {
        match scope {
            owner::Scope::Exact(owner) => Some(owner.lane().position().into()),
            owner::Scope::Any => None,
        }
    }

    pub(super) fn is_stale<S>(scope: owner::Scope<S>, state: Option<&owned::Owner<S>>) -> bool {
        match scope {
            owner::Scope::Exact(owner) => state.is_none_or(|state| state.current(owner).is_err()),
            owner::Scope::Any => false,
        }
    }

    pub(super) fn notify<'d, F, T: Copy, S>(
        scope: owner::Scope<S>,
        peek: Option<Peek<'_, 'd, F, T, S>>,
    ) -> Self {
        let Some(peek) = peek else {
            return Self::Idle;
        };
        if Self::is_stale(scope, peek.state()) {
            return Self::Idle;
        }
        if let Some(head) = peek.front() {
            head.binding.parent().wake();
            return Self::Ready;
        }
        let Some(local) = peek.owners().context().peek() else {
            return Self::Idle;
        };
        let Ok(head) = peek.try_at(local) else {
            unreachable!("binding")
        };
        head.binding.parent().wake();
        Self::Pending
    }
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
            slab::Vacancy::Full => Self::Task(node::Error::Capacity {
                requested: num::NonZero::<usize>::MIN,
                available: 0,
            }),
            slab::Vacancy::NoIdentity => Self::IdentityExhausted,
        }
    }
}

impl<Source> From<node::Error> for Error<Source> {
    fn from(error: node::Error) -> Self {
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
    mem::size_of::<Result<Pool<'static, (), ()>, PrepareError>>()
        == mem::size_of::<Pool<'static, (), ()>>()
);
