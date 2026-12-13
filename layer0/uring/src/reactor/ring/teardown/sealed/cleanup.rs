use dope_sys::{
    io::{Close, Retry as _, reactor::complete},
    memory::{self, buffer::Canary},
    probe::cleanup::Failure,
    ring::{create, map},
};
use o3::mem::slot::Occupied;

use crate::{
    BufferBuild, Fault, Primary,
    reactor::ring::teardown::{
        Closed, Open, Pending, Provided, Registration, Resources, State, close_buffers,
    },
};

impl<T: complete::Token, L: Canary, P: Copy + From<Primary> + From<memory::Error>>
    memory::Cleanup<P> for Resources<T, L, P>
{
    type Error = Fault<T>;

    fn try_close<'p>(state: Occupied<'p, Self>) -> Result<P, Occupied<'p, Self>> {
        let (Self(state), slot) = state.take();
        match state {
            State::Ring(state) => state
                .retry()
                .map(|cause| Primary::Ring(cause).into())
                .map_err(State::Ring),
            State::Probe(state) => return state.advance(slot),
            State::Unbound(pending) => advance(pending).map_err(State::Unbound),
            State::Bound { pending, context } => match advance(pending) {
                Err(pending) => Err(State::Bound { pending, context }),
                Ok(primary) => close_buffers(primary, context.try_close())
                    .map_err(|buffers| State::Unbound(Pending::Buffers(buffers))),
            },
        }
        .map_err(|state| slot.insert(Self(state)))
    }

    fn primary(&self) -> P {
        match &self.0 {
            State::Ring(state) => Primary::Ring(memory::Cleanup::primary(state)).into(),
            State::Probe(state) => state.primary(),
            State::Unbound(pending) | State::Bound { pending, .. } => pending.primary(),
        }
    }

    fn failure(&self) -> Fault<T> {
        match &self.0 {
            State::Ring(state) => {
                create::Failure::Storage(map::Storage::Ring(memory::Cleanup::failure(state)))
            }
            State::Probe(state) => probe_error(state.failure()),
            State::Unbound(pending) | State::Bound { pending, .. } => pending.failure(),
        }
    }
}

fn advance<T: complete::Token, P: Copy + From<Primary> + From<memory::Error>>(
    pending: Pending<T, P>,
) -> Result<P, Pending<T, P>> {
    let (primary, buffers) = match pending {
        Pending::Buffers(state) => return buffer(state).map_err(Pending::Buffers),
        Pending::Open(Open { ring, buffers }) => {
            return match buffer(buffers) {
                Ok(primary) => Pending::close_raw(ring, primary),
                Err(buffers) => Err(Pending::Open(Open { ring, buffers })),
            };
        }
        Pending::Raw(Closed { primary, current }) => {
            let (owner, _) = current.recover().into_parts();
            return owner
                .try_close()
                .map(|()| primary)
                .map_err(|current| Pending::Raw(Closed { primary, current }));
        }
        Pending::Provided(Provided {
            primary,
            current,
            buffers,
        }) => {
            let (owner, _) = current.recover().into_parts();
            if let Err(current) = owner.try_close() {
                return Err(Pending::Provided(Provided {
                    primary,
                    current,
                    buffers,
                }));
            }
            (primary, buffers)
        }
        Pending::Registration(Registration { current, buffers }) => match current.retry() {
            Ok(cause) => (Primary::Register(cause).into(), buffers),
            Err(current) => {
                return Err(Pending::Registration(Registration { current, buffers }));
            }
        },
    };
    close_buffers(primary, buffers.try_close()).map_err(Pending::Buffers)
}
fn buffer<P>(state: BufferBuild<P>) -> Result<P, BufferBuild<P>> {
    let (cleanup, primary) = state.into_parts();
    let (owner, _) = cleanup.recover().into_parts();
    match owner.try_close() {
        Ok(()) => Ok(primary),
        Err(cleanup) => Err(BufferBuild::new(cleanup, primary)),
    }
}

fn probe_error<S, W>(cause: Failure<S, W>) -> create::Failure<S, W> {
    match cause {
        Failure::Storage(error) => create::Failure::Storage(error),
        Failure::Wait(error) => create::Failure::Wait(error),
    }
}
