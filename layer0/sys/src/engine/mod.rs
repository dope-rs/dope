use std::{convert::Infallible, fmt::Debug, mem, os::fd::OwnedFd, task, time};

use o3::{
    base::num::bounded,
    buffer::storage::provided::native,
    depot::capacity,
    mem::{
        quota,
        slot::{self, Fork, Occupied},
    },
};

use crate::{
    engine::{admit::Boot, ring::config::Build},
    io::{
        Close,
        reactor::{complete, submit::Slot},
        socket::{self, Prepare, accept, route},
    },
    memory::{self, buffer},
    ring::{cqe, enter},
    table,
};

pub mod admit;
pub mod register;
pub mod ring;
pub mod shutdown;

pub enum Rejected<'p, P, D, C, R> {
    Refused(P),
    Removed(D),
    Cleanup(Occupied<'p, C>),
    Release(Occupied<'p, R>),
}

impl<'p, P, D, C, R> From<Result<P, Occupied<'p, C>>> for Rejected<'p, P, D, C, R> {
    fn from(result: Result<P, Occupied<'p, C>>) -> Self {
        match result {
            Ok(cause) => Self::Refused(cause),
            Err(state) => Self::Cleanup(state),
        }
    }
}

type Setup<S, T, Q> = Recovery<<S as Native>::Kept<T>, <S as Native>::Freed<T>, Q>;

type Opened<'p, S, T, Q> = Result<
    Boot<(
        <S as Native>::Ring<T>,
        <S as Native>::Pool,
        slot::Vacant<'p, Q>,
    )>,
    Rejected<
        'p,
        <S as Native>::Refuse<T>,
        (<S as Native>::Removed, Slot),
        <S as Native>::Kept<T>,
        <S as Native>::Freed<T>,
    >,
>;

/// Backing for the one recovery owner a native construction can return.
#[repr(transparent)]
pub struct Recovery<C, R, Q = ()>(mem::MaybeUninit<Fork<C, Fork<R, Q>>>);

impl<C, R, Q> Default for Recovery<C, R, Q> {
    fn default() -> Self {
        Self(mem::MaybeUninit::uninit())
    }
}

impl<C, R, Q> Recovery<C, R, Q> {
    pub fn ready<T, P>(&mut self, ring: T, pool: P) -> Boot<(T, P, slot::Vacant<'_, Q>)> {
        let place = slot::Vacant::new(&mut self.0).after::<(), Q>();
        Boot::new((ring, pool, place))
    }

    pub fn cleanup_slot(&mut self) -> slot::Vacant<'_, C> {
        slot::Vacant::new(&mut self.0).after::<(), C>()
    }

    pub fn cleanup<P, D>(&mut self, state: C) -> Rejected<'_, P, D, C, R> {
        Rejected::Cleanup(self.cleanup_slot().insert(state))
    }

    pub fn release<P, D>(&mut self, state: R) -> Rejected<'_, P, D, C, R> {
        Rejected::Release(
            slot::Vacant::new(&mut self.0)
                .after::<(), R>()
                .insert(state),
        )
    }
}

pub trait Native: Prepare + route::Source {
    const SYNC_CLOSE: bool;

    type Ring<T: complete::Token>: Port<T, Error = Self::Poll>
        + Install<Slot, Self::Handle, Error = Self::Update>
        + for<'a> Install<Slot, Self::Lease<'a>, Error = Self::Update>
        + Close;
    type Poll;
    type Update;
    type Pool: memory::Context + native::raw::Context;
    type Refuse<T: complete::Token>: Copy;
    type Removed: Copy;
    type Kept<T: complete::Token>: memory::Cleanup<Self::Refuse<T>>;
    type Freed<T: complete::Token>: memory::Cleanup<(Self::Removed, Slot)>;
    type Stopped<T: complete::Token>: shutdown::Cleanup;

    fn try_new<'p, T, Q>(
        config: Build,
        recovery: &'p mut Setup<Self, T, Q>,
    ) -> Opened<'p, Self, T, Q>
    where
        T: complete::Token;

    fn try_stop<T: complete::Token>(
        ring: Self::Ring<T>,
        context: Self::Pool,
    ) -> Result<(), Self::Stopped<T>>;
}

pub trait Inputs: Copy {
    fn now(self) -> time::Instant;
    fn civil(self) -> time::SystemTime;
    fn fill<const N: usize>(
        self,
        dst: &mut mem::MaybeUninit<[u8; N]>,
    ) -> Result<&mut [u8; N], crate::Errno>;
}

impl<T: crate::thread::Thread + Copy> Inputs for T {
    fn now(self) -> time::Instant {
        time::Instant::now()
    }

    fn civil(self) -> time::SystemTime {
        time::SystemTime::now()
    }

    fn fill<const N: usize>(
        self,
        dst: &mut mem::MaybeUninit<[u8; N]>,
    ) -> Result<&mut [u8; N], crate::Errno> {
        Self::entropy(dst)
    }
}

pub trait Install<S, H> {
    type Error;

    fn install(&mut self, slot: S, handle: H) -> Result<(), Self::Error>;
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[must_use = "pending backend events must be drained before blocking"]
pub enum Drain {
    /// The visible event queue was empty after synchronization.
    Drained,
    /// Visible events require another reactor turn.
    Pending,
}

impl From<task::Poll<()>> for Drain {
    fn from(state: task::Poll<()>) -> Self {
        match state {
            task::Poll::Ready(()) => Self::Drained,
            task::Poll::Pending => Self::Pending,
        }
    }
}

pub enum Local {
    Packet,
    Terminal,
    File(OwnedFd),
    Accept(accept::Error),
    Socket([u8; 3], Result<(), socket::Create>),
    Install([u8; 3], table::Install<u32>),
}

impl From<Infallible> for Local {
    fn from(never: Infallible) -> Self {
        match never {}
    }
}

pub struct Receipt<T, X> {
    pub raw: cqe::Cqe<T>,
    pub local: Option<complete::Dequeued<X>>,
}

pub trait Publish {
    /// Acquires the kernel's published tail without driving I/O after a failed submission.
    fn snapshot(&mut self);
    fn publish(&mut self);
    fn flush(&mut self);
}

impl Publish for Infallible {
    fn snapshot(&mut self) {
        match *self {}
    }

    fn publish(&mut self) {
        match *self {}
    }

    fn flush(&mut self) {
        match *self {}
    }
}

pub trait Port<T: complete::Token>: buffer::Release {
    type Output: Publish;
    type Extra: Into<Local>;
    type Retirement: Default + Into<Retirement>;
    type Reject: Copy + Eq + Debug;
    type Rest: IntoIterator<Item = Option<Self::Error>>;
    type Error;
    type Queue<'a>: Queue<'a, T, Reject = Self::Reject, Retirement = Self::Retirement>
    where
        Self: 'a;

    fn is_terminal(_: &Self::Extra) -> bool {
        false
    }
    fn acquire(&mut self) -> Result<(), Self::Reject>;
    fn pop(&mut self) -> Option<Receipt<T, Self::Extra>>;
    fn refresh(&mut self) -> Result<bounded::raw::U32<0, { u32::MAX }>, Self::Reject>;
    fn output(&mut self) -> Option<&mut Self::Output>;
    fn submission(&mut self) -> Self::Queue<'_>;
    fn submit(&mut self) -> Result<(), Self::Error> {
        self.commit()
    }
    fn commit(&mut self) -> Result<(), Self::Error>;
    fn advance(&mut self) -> Result<enter::Progress, Self::Error>;
    fn try_wait(&mut self, timeout: Option<time::Duration>) -> Result<(), Self::Error>;
    fn enter_turn<Tag>(
        &mut self,
        timeout: Option<time::Duration>,
        commit: bool,
        _: &quota::Ledger<Tag>,
    ) -> Result<(), Self::Error> {
        if commit {
            self.commit()
        } else {
            self.try_wait(timeout)
        }
    }
    fn try_idle(
        &mut self,
    ) -> Result<Option<<Self::Queue<'_> as Queue<'_, T>>::Vacancy>, Self::Error>;
    fn cancel_all(&mut self) -> Result<(), (Self::Error, Self::Rest)>;
    fn retire(&mut self) -> Option<crate::Errno>;
    fn can_accept(&self) -> bool;
}

#[derive(Default)]
pub enum Retirement {
    #[default]
    Submitted,
    Closed(Option<crate::Errno>),
}

impl From<()> for Retirement {
    fn from((): ()) -> Self {
        Self::Submitted
    }
}

pub trait Queue<'a, T: complete::Token>: Sized {
    type Reject: Copy;
    type Vacancy: admit::Service<T, Reject = Self::Reject>;
    type Chain<const N: usize>: admit::Chain<T, N>;
    type Entry;
    type Retirement: Default + Into<Retirement>;

    fn try_retire(
        self,
        _: Slot,
        entry: Self::Entry,
    ) -> Result<task::Poll<Self::Retirement>, admit::Error<Self::Reject>> {
        self.try_submit(&[entry])
    }

    fn try_submit<const N: usize>(
        self,
        entries: &[Self::Entry; N],
    ) -> Result<task::Poll<Self::Retirement>, admit::Error<Self::Reject>> {
        self.try_push(entries)
            .map(|()| task::Poll::Ready(Self::Retirement::default()))
    }

    fn is_empty(&self) -> bool;
    fn try_one(self) -> Result<Self::Vacancy, admit::Error<Self::Reject>>;
    fn try_acquire(self) -> Result<Self::Vacancy, admit::Error<Self::Reject>> {
        self.try_one()
    }
    fn try_reserve<const N: usize>(
        self,
        limit: capacity::Limit<N>,
    ) -> Result<Self::Chain<N>, admit::Error<Self::Reject>>;
    fn try_push<const N: usize>(
        self,
        entries: &[Self::Entry; N],
    ) -> Result<(), admit::Error<Self::Reject>>;
}
