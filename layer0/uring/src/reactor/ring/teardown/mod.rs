use crate::reactor::register::owned;
use dope_sys::{
    io::Close,
    kernel, memory,
    memory::{Cleanup as _, Failure as _, buffer::provided},
    ring::{create, map, map::Unmap as _},
    table::token,
};
use o3::mem::slot;
use std::marker::PhantomData;

use crate::{
    BufferBuild, Fault, Primary, Ring, error,
    reactor::{
        buffers::{self, cleanup, probe::Canary},
        mappings, register,
        ring::{self, Stored, wait::recovery::Recover},
    },
};

mod sealed;

pub struct Resources<T: token::Codec, L: memory::raw::Canary, P>(State<T, L, P>);

pub(crate) struct Build<T, L, P>(Result<P, Pending<T, P>>, PhantomData<fn(L) -> L>);

enum State<T: token::Codec, L: memory::raw::Canary, P> {
    Ring(ring::Cleanup),
    Probe(Recover<T, L, P>),
    Unbound(Pending<T, P>),
    Bound {
        pending: Pending<T, P>,
        context: mappings::Region,
    },
}

enum Pending<T, P> {
    Buffers(BufferBuild<P>),
    Open(Open<T, P>),
    Raw(Closed<T, P>),
    Provided(Provided<T, P>),
    Registration(Registration<T>),
}

struct Open<T, P> {
    ring: ring::Release<T, ()>,
    buffers: BufferBuild<P>,
}

struct Closed<T, P> {
    primary: P,
    current: ring::Closing<T>,
}

struct Provided<T, P> {
    primary: P,
    current: owned::Retained<T>,
    buffers: mappings::Region,
}

struct Registration<T> {
    current: register::Cleanup<T>,
    buffers: mappings::Region,
}

impl<T: token::Codec, L: memory::raw::Canary, P> Resources<T, L, P> {
    pub fn close_ring<'p>(
        ring: Ring<T>,
        primary: P,
        slot: slot::raw::Vacant<'p, Self>,
    ) -> Stored<'p, T, L, P> {
        match ring.try_close() {
            Ok(()) => Ok(primary),
            Err(current) => Err(slot.insert(Self::raw(primary, current))),
        }
    }

    pub(crate) fn raw(primary: P, current: ring::Closing<T>) -> Self {
        Self(State::Unbound(Pending::Raw(Closed { primary, current })))
    }
}

impl<T: token::Codec, L: memory::raw::Canary, P> From<ring::Cleanup> for Resources<T, L, P> {
    fn from(state: ring::Cleanup) -> Self {
        Self(State::Ring(state))
    }
}

impl<T: token::Codec, L: memory::raw::Canary, P> From<Recover<T, L, P>> for Resources<T, L, P> {
    fn from(state: Recover<T, L, P>) -> Self {
        Self(State::Probe(state))
    }
}

impl<T: token::Codec, L: memory::raw::Canary, P: Copy + From<Primary> + From<memory::Error>>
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
        slot: slot::raw::Vacant<'p, Self>,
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

    pub(crate) fn registration(
        state: register::Attempt<T>,
        buffers: buffers::raw::Producer<L>,
    ) -> Build<T, L, P> {
        let buffers = buffers.into_region();
        let result = match state.try_close() {
            Ok(error) => close_buffers(Primary::Register(error).into(), buffers.try_close())
                .map_err(Pending::Buffers),
            Err(current) => Err(Pending::Registration(Registration { current, buffers })),
        };
        Build(result, PhantomData)
    }

    pub(crate) fn provided(
        cause: kernel::Errno<error::Register<22>>,
        ring: owned::Registered<T>,
        buffers: buffers::raw::Producer<L>,
    ) -> Build<T, L, P> {
        let buffers = buffers.into_region();
        let primary = Primary::Provided(cause).into();
        let result = match ring.try_close() {
            Ok(()) => close_buffers(primary, buffers.try_close()).map_err(Pending::Buffers),
            Err(current) => Err(Pending::Provided(Provided {
                primary,
                current,
                buffers,
            })),
        };
        Build(result, PhantomData)
    }
}

impl<T: token::Codec, L: memory::raw::Canary, P: Copy + From<Primary> + From<memory::Error>>
    Build<T, L, P>
{
    pub(crate) fn into_result<'p>(
        self,
        slot: slot::raw::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        self.0
            .map_err(|pending| slot.insert(Resources(State::Unbound(pending))))
    }

    pub(crate) fn close<'p>(
        self,
        context: buffers::raw::Context<L>,
        slot: slot::raw::Vacant<'p, Resources<T, L, P>>,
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

impl<T: token::Codec, P: Copy + From<Primary> + From<memory::Error>> Pending<T, P> {
    fn primary(&self) -> P {
        match self {
            Self::Buffers(state) => *state.error(),
            Self::Open(Open { buffers, .. }) => *buffers.error(),
            Self::Raw(Closed { primary, .. }) | Self::Provided(Provided { primary, .. }) => {
                *primary
            }
            Self::Registration(Registration { current, .. }) => {
                Primary::Register(current.primary()).into()
            }
        }
    }

    fn failure(&self) -> Fault<T> {
        match self {
            Self::Buffers(state) => create::Failure::Memory(state.value().failure()),
            Self::Open(Open { buffers, .. }) => create::Failure::Memory(buffers.value().failure()),
            Self::Raw(Closed { current, .. }) => create::Failure::Storage(current.failure()),
            Self::Provided(Provided { current, .. }) => create::Failure::Storage(current.failure()),
            Self::Registration(Registration { current, .. }) => {
                create::Failure::Storage(map::Storage::Ring(current.failure()))
            }
        }
    }
}

impl<T: token::Codec, P: Copy + From<Primary> + From<memory::Error>> Pending<T, P> {
    fn close_raw(ring: ring::Release<T, ()>, primary: P) -> Result<P, Self> {
        match ring.try_close() {
            Ok(()) => Ok(primary),
            Err(current) => Err(Self::Raw(Closed { primary, current })),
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
