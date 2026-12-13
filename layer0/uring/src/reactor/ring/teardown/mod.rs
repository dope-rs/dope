use dope_sys::{
    io::{Close, reactor::complete},
    kernel,
    memory::{self, Failure as _, buffer, buffer::provided},
    ring::{create, map::Unmap as _},
};
use o3::mem::slot;
use std::marker::PhantomData;

use crate::{
    BufferBuild, Fault, Primary, Ring, error,
    reactor::{
        buffers::{self, cleanup, probe::Canary},
        mappings,
        ring::{self, Stored, wait::recovery::Recovery},
    },
};

mod sealed;

pub struct Resources<T: complete::Token, L: buffer::Canary, P>(State<T, L, P>);

pub(crate) struct Build<T, L, P>(Result<P, Pending<T, P>>, PhantomData<fn(L) -> L>);

enum State<T: complete::Token, L: buffer::Canary, P> {
    Ring(ring::Cleanup),
    Probe(Recovery<T, L, P>),
    Unbound(Pending<T, P>),
    Bound {
        pending: Pending<T, P>,
        context: mappings::Region,
    },
}

enum Pending<T, P> {
    Buffers(BufferBuild<P>),
    Open(Open<T, P>),
    Ring(Closed<T, P>),
}

struct Open<T, P> {
    ring: ring::Release<T, ()>,
    buffers: BufferBuild<P>,
}

struct Closed<T, P> {
    primary: P,
    current: ring::Closing<T>,
    buffers: Option<mappings::Region>,
}

impl<T: complete::Token, L: buffer::Canary, P> Resources<T, L, P> {
    pub fn close_ring<'p>(
        ring: Ring<T>,
        primary: P,
        slot: slot::Vacant<'p, Self>,
    ) -> Stored<'p, T, L, P> {
        match ring.try_close() {
            Ok(()) => Ok(primary),
            Err(current) => Err(slot.insert(Self::raw(primary, current))),
        }
    }

    pub(crate) fn raw(primary: P, current: ring::Closing<T>) -> Self {
        Self(State::Unbound(Pending::Ring(Closed {
            primary,
            current,
            buffers: None,
        })))
    }
}

impl<T: complete::Token, L: buffer::Canary, P> From<ring::Cleanup> for Resources<T, L, P> {
    fn from(state: ring::Cleanup) -> Self {
        Self(State::Ring(state))
    }
}

impl<T: complete::Token, L: buffer::Canary, P> From<Recovery<T, L, P>> for Resources<T, L, P> {
    fn from(state: Recovery<T, L, P>) -> Self {
        Self(State::Probe(state))
    }
}

impl<T: complete::Token, L: buffer::Canary, P: Copy + From<Primary> + From<memory::Error>>
    Resources<T, L, P>
{
    pub(crate) fn open<F: provided::Failure<Cleanup = cleanup::Cleanup>>(
        ring: Ring<T>,
        fault: F,
    ) -> Build<T, L, P> {
        let (error, cleanup) = fault.into_parts();
        let primary = P::from(error);
        let ring = ring.into_release(());
        let result = match cleanup {
            Some(cleanup) => Err(Pending::Open(Open {
                ring,
                buffers: BufferBuild::new(cleanup, primary),
            })),
            None => Pending::close_raw(ring, primary),
        };
        Build(result, PhantomData)
    }

    pub fn canary<'p>(
        ring: Ring<T>,
        primary: P,
        buffers: Canary<L>,
        slot: slot::Vacant<'p, Self>,
    ) -> Stored<'p, T, L, P> {
        match cleanup::Pending::from(buffers).try_close() {
            Ok(()) => Self::close_ring(ring, primary, slot),
            Err(cleanup) => Err(slot.insert(Self::unmap(ring, primary, cleanup))),
        }
    }

    pub(crate) fn unmap(ring: Ring<T>, primary: P, cleanup: cleanup::Cleanup) -> Self {
        Self(State::Unbound(Pending::Open(Open {
            ring: ring.into_release(()),
            buffers: BufferBuild::new(cleanup, primary),
        })))
    }

    pub(crate) fn provided(
        cause: kernel::Errno<error::Register<22>>,
        ring: Ring<T>,
        buffers: buffers::Producer<L>,
    ) -> Build<T, L, P> {
        let buffers = buffers.into_region();
        let primary = Primary::Provided(cause).into();
        let result = match ring.try_close() {
            Ok(()) => close_buffers(primary, buffers.try_close()).map_err(Pending::Buffers),
            Err(current) => Err(Pending::Ring(Closed {
                primary,
                current,
                buffers: Some(buffers),
            })),
        };
        Build(result, PhantomData)
    }
}

impl<T: complete::Token, L: buffer::Canary, P: Copy + From<Primary> + From<memory::Error>>
    Build<T, L, P>
{
    pub(crate) fn into_result<'p>(
        self,
        slot: slot::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        self.0
            .map_err(|pending| slot.insert(Resources(State::Unbound(pending))))
    }

    pub(crate) fn close<'p>(
        self,
        context: buffers::Context<L>,
        slot: slot::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        let context = context.into_region();
        match self.0 {
            Ok(primary) => close_buffers(primary, context.try_close()).map_err(|buffers| {
                slot.insert(Resources(State::Unbound(Pending::Buffers(buffers))))
            }),
            Err(pending) => Err(slot.insert(Resources(State::Bound { pending, context }))),
        }
    }
}

impl<T: complete::Token, P: Copy + From<Primary> + From<memory::Error>> Pending<T, P> {
    fn primary(&self) -> P {
        match self {
            Self::Buffers(state) => *state.error(),
            Self::Open(Open { buffers, .. }) => *buffers.error(),
            Self::Ring(Closed { primary, .. }) => *primary,
        }
    }

    fn failure(&self) -> Fault<T> {
        match self {
            Self::Buffers(state) => create::Failure::Memory(state.value().failure()),
            Self::Open(Open { buffers, .. }) => create::Failure::Memory(buffers.value().failure()),
            Self::Ring(Closed { current, .. }) => create::Failure::Storage(current.failure()),
        }
    }

    fn close_raw(ring: ring::Release<T, ()>, primary: P) -> Result<P, Self> {
        match ring.try_close() {
            Ok(()) => Ok(primary),
            Err(current) => Err(Self::Ring(Closed {
                primary,
                current,
                buffers: None,
            })),
        }
    }
}

fn close_buffers<P>(
    primary: P,
    closed: Result<(), <mappings::Region as Close>::State>,
) -> Result<P, BufferBuild<P>> {
    match closed {
        Ok(()) => Ok(primary),
        Err(current) => Err(BufferBuild::new(cleanup::Cleanup::region(current), primary)),
    }
}
