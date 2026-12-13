use std::{mem, ops, os::fd::OwnedFd};

use dope_sys::{
    engine::shutdown,
    io::{self, Cleanup, reactor::complete},
    kernel,
    memory::{self, Failure as _},
    ring::{cqe, map, register},
};
use o3::{
    base::{marker::ThreadBound, num::bounded},
    mem::Rejected,
};

use crate::{
    Register, Ring, error,
    reactor::{mappings, register::Authority, ring, sq},
};

type Unregister = kernel::Errno<register::Unregister>;

/// Failed registration release retains the authority until it can be retried.
pub struct Retained<T>(State<T>);

enum State<T> {
    Registered(Rejected<ring::Release<T>, Unregister>),
    Mapping(ring::Closing<T>),
}

pub struct Pending<T>(Live<T>);

enum Live<T> {
    Registered(ring::Release<T>),
    Mapping(<ring::Closing<T> as io::Retry>::Owner),
}

pub(crate) struct Buffered<P, const GROUP: u16, R> {
    pub(crate) owner: R,
    pub(crate) storage: P,
}

#[derive(Debug)]
pub struct Registered<T, A = Authority> {
    pub(crate) ring: Ring<T>,
    auth: A,
    publication: Publication,
}

#[repr(u8)]
#[derive(Debug)]
enum Publication {
    Clean,
    Pending,
}

impl Publication {
    fn publish<T>(self, ring: &mut Ring<T>) {
        if let Self::Pending = self {
            ring.completion().publish();
        }
    }
}

#[must_use = "occupied fixed-file authority must be removed or returned to its owner"]
#[repr(transparent)]
pub struct Occupied {
    slot: sq::Fixed,
    local: ThreadBound,
}

impl Occupied {
    pub(crate) const fn new(slot: sq::Fixed) -> Self {
        Self {
            slot,
            local: ThreadBound::NEW,
        }
    }
}

impl<P, const GROUP: u16, R> Buffered<P, GROUP, R> {
    pub(crate) fn storage_mut(&mut self) -> &mut P {
        &mut self.storage
    }
}

impl<T, A> Registered<T, A> {
    pub(crate) const fn new(ring: Ring<T>, auth: A) -> Self {
        Self {
            ring,
            auth,
            publication: Publication::Clean,
        }
    }
}

impl<T> Registered<T, Option<OwnedFd>> {
    pub(crate) fn retire(&mut self) -> Option<dope_sys::Errno> {
        let reader = self.auth.take()?;
        self.publish();
        self.ring.fd.retire(reader)
    }
}

impl<T> io::Close for Registered<T, Option<OwnedFd>> {
    type State = ring::Closing<T>;

    fn try_close(mut self) -> Result<(), Self::State> {
        self.publication.publish(&mut self.ring);
        self.ring.try_close()
    }
}

impl<T> io::Close for Registered<T> {
    type State = Retained<T>;

    fn try_close(mut self) -> Result<(), Self::State> {
        self.publication.publish(&mut self.ring);
        self.ring.into_release(self.auth).try_close()
    }
}

impl<T> Retained<T> {
    pub(crate) fn registered(owner: ring::Release<T>, error: Unregister) -> Self {
        Self(State::Registered(Rejected::new(owner, error)))
    }

    pub(crate) fn mapping(owner: ring::Closing<T>) -> Self {
        Self(State::Mapping(owner))
    }
}

impl<T> io::Retry for Retained<T> {
    type Failure = map::Storage<kernel::Errno<error::Unmap>>;
    type Owner = Pending<T>;

    fn recover(self) -> Rejected<Self::Owner, Self::Failure> {
        match self.0 {
            State::Registered(failure) => {
                let (owner, cause) = failure.into_parts();
                Rejected::new(Pending(Live::Registered(owner)), cause.into())
            }
            State::Mapping(failure) => {
                let (owner, cause) = io::Retry::recover(failure).into_parts();
                Rejected::new(Pending(Live::Mapping(owner)), cause.into())
            }
        }
    }
}

impl<T> io::Close for Pending<T> {
    type State = Retained<T>;

    fn try_close(self) -> Result<(), Self::State> {
        match self.0 {
            Live::Registered(owner) => owner.try_close(),
            Live::Mapping(owner) => owner.try_close().map_err(Retained::mapping),
        }
    }
}

impl<T> map::Unmap for Retained<T> {
    type Error = kernel::Errno<error::Unmap>;

    fn failure(&self) -> map::Storage<Self::Error> {
        match &self.0 {
            State::Registered(failure) => (*failure.error()).into(),
            State::Mapping(failure) => map::Unmap::failure(failure),
        }
    }
}

impl<P, const GROUP: u16, R> ops::Deref for Buffered<P, GROUP, R> {
    type Target = R;

    fn deref(&self) -> &Self::Target {
        &self.owner
    }
}

impl<P, const GROUP: u16, R> ops::DerefMut for Buffered<P, GROUP, R> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.owner
    }
}

const _: () = {
    assert!(mem::size_of::<Retained<()>>() == 7 * mem::size_of::<usize>());
    assert!(mem::align_of::<Retained<()>>() == mem::align_of::<usize>());
    assert!(mem::size_of::<Buffered<(), 1, Ring<()>>>() == mem::size_of::<Ring<()>>());
    assert!(mem::align_of::<Buffered<(), 1, Ring<()>>>() == mem::align_of::<Ring<()>>());
    assert!(mem::size_of::<Buffered<(), 1, Registered<()>>>() == mem::size_of::<Registered<()>>());
    assert!(
        mem::size_of::<Buffered<(), 1, ring::Closing<()>>>() == mem::size_of::<ring::Closing<()>>()
    );
    assert!(mem::align_of::<Registered<()>>() == mem::align_of::<Ring<()>>());
    assert!(mem::size_of::<Publication>() == mem::size_of::<bool>());
    assert!(mem::align_of::<Publication>() == mem::align_of::<bool>());
    assert!(
        mem::size_of::<Registered<()>>() <= mem::size_of::<Ring<()>>() + mem::size_of::<usize>()
    );
    assert!(mem::size_of::<Occupied>() == mem::size_of::<sq::Fixed>());
    assert!(mem::align_of::<Occupied>() == mem::align_of::<sq::Fixed>());
};

impl Occupied {
    pub fn slot(&self) -> sq::Fixed {
        self.slot
    }
}

impl<T, A> Registered<T, A> {
    pub fn sq(&mut self) -> sq::Queue<'_, T>
    where
        T: complete::Token,
    {
        self.ring.sq()
    }
    pub fn registry(&mut self) -> Register<'_> {
        self.ring.registry()
    }
    pub fn acquire(&mut self) {
        self.ring.completion().acquire();
    }
    pub fn pop(&mut self) -> Option<cqe::Cqe<T>> {
        let entry = self.ring.completion().pop()?;
        self.publication = Publication::Pending;
        Some(entry)
    }
    pub fn publish(&mut self) {
        mem::replace(&mut self.publication, Publication::Clean).publish(&mut self.ring);
    }
    pub fn refresh(&mut self) -> bounded::raw::U32<0, { u32::MAX }> {
        self.publish();
        let mut queue = self.ring.completion();
        queue.acquire();
        queue.len()
    }
}

#[repr(transparent)]
pub struct Closing<P: io::Close, R>(pub Cleanup<(R, P), P::State>);

pub struct Releasing<P: io::Close, R>(Cleanup<(R, P), <P::State as io::Retry>::Owner>);

impl<P: io::Close, R> Closing<P, R> {
    pub(crate) fn close(result: Result<(), R>, storage: P) -> Result<(), Self> {
        match result {
            Ok(()) => storage
                .try_close()
                .map_err(|state| Self(Cleanup::Storage(state))),
            Err(owner) => Err(Self(Cleanup::Owner((owner, storage)))),
        }
    }
}

impl<P: io::Close, R: io::Retry> io::Retry for Closing<P, R> {
    type Failure = Cleanup<R::Failure, <P::State as io::Retry>::Failure>;
    type Owner = Releasing<P, R::Owner>;

    fn recover(self) -> Rejected<Self::Owner, Self::Failure> {
        match self.0 {
            Cleanup::Owner((owner, storage)) => {
                let (owner, error) = owner.recover().into_parts();
                Rejected::new(
                    Releasing(Cleanup::Owner((owner, storage))),
                    Cleanup::Owner(error),
                )
            }
            Cleanup::Storage(state) => {
                let (state, error) = state.recover().into_parts();
                Rejected::new(Releasing(Cleanup::Storage(state)), Cleanup::Storage(error))
            }
        }
    }
}

impl<P: io::Close, R: io::Close> io::Close for Releasing<P, R> {
    type State = Closing<P, R::State>;

    fn try_close(self) -> Result<(), Self::State> {
        match self.0 {
            Cleanup::Owner((owner, storage)) => Closing::close(owner.try_close(), storage),
            Cleanup::Storage(state) => state
                .try_close()
                .map_err(|state| Closing(Cleanup::Storage(state))),
        }
    }
}

impl<P, R> Closing<P, R>
where
    P: io::Close<State: memory::Failure>,
    R: map::Unmap,
{
    fn cause(&self) -> Cleanup<map::Storage<R::Error>, memory::Error> {
        match &self.0 {
            Cleanup::Owner((owner, _)) => Cleanup::Owner(owner.failure()),
            Cleanup::Storage(state) => Cleanup::Storage(state.failure()),
        }
    }
}

impl<P, R> map::Unmap for Closing<P, R>
where
    P: io::Close<State: memory::Failure + io::Retry<Failure: Into<memory::Error>>>,
    R: map::Unmap,
{
    type Error = R::Error;

    fn failure(&self) -> map::Storage<Self::Error> {
        self.cause().into()
    }
}

impl<R: map::Unmap> shutdown::Cleanup for Closing<mappings::Region, R> {
    type Error = R::Error;

    fn failure(&self) -> shutdown::Failure<Self::Error> {
        self.cause().into()
    }
}
