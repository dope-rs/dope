use crate::reactor::register::owned;
use dope_sys::{
    io::Close,
    kernel, memory,
    probe::{State, Stopped, cleanup::Failure},
    ring::map::{Storage, Unmap},
    table::token,
};
use o3::mem::slot;

use crate::{
    Identity, ProbeFault, Ring, error,
    reactor::{
        Held,
        buffers::{cleanup, probe::Canary},
        ring::{
            self, Session, Stage, Stored,
            session::Direct,
            teardown::Resources,
            wait::{self, Owner as _, Waiting},
        },
    },
};

pub(in crate::reactor::ring) mod raw;

type Closed<S> = <S as Close>::State;
type Error<T> = Failure<Storage<kernel::Errno<error::Unmap>>, ProbeFault<T>>;
type Retained<T, F> = Stage<T, cleanup::Pending, F>;

pub(in crate::reactor::ring) struct Recover<T: token::Codec, L: memory::raw::Canary, P> {
    primary: P,
    state: Pending<T, L>,
}

enum Pending<T: token::Codec, L: memory::raw::Canary> {
    File(Held<ring::Closing<T>, owned::Occupied>),
    Session(Closed<Session<T, Canary<L>>>),
    Receive(Closed<Session<T, Canary<L>, owned::Occupied>>),
    Socket(Closed<Session<T, Canary<L>, Direct>>),
    Option(Stopped<Retained<T, Direct>, ProbeFault<T>>),
    Cancel(Stopped<Retained<T, owned::Occupied>, ProbeFault<T>>),
}

impl<T: token::Codec, L: memory::raw::Canary, P: Copy> Recover<T, L, P> {
    pub(in crate::reactor::ring) fn primary(&self) -> P {
        self.primary
    }

    pub(in crate::reactor::ring) fn failure(&self) -> Error<T> {
        match &self.state {
            Pending::File(state) => Failure::Storage(state.failure()),
            Pending::Session(state) => Failure::Storage(state.failure()),
            Pending::Receive(state) => Failure::Storage(state.failure()),
            Pending::Socket(state) => Failure::Storage(state.failure()),
            Pending::Option(stopped) => Failure::Wait(stopped.cause),
            Pending::Cancel(stopped) => Failure::Wait(stopped.cause),
        }
    }
    pub(in crate::reactor::ring) fn file<'p>(
        ring: Ring<T>,
        primary: P,
        file: owned::Occupied,
        slot: slot::raw::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        let closed = ring.try_close().map_err(|ring| Held::new(ring, file));
        Self::closed(closed, primary, Pending::File, slot)
    }

    pub(in crate::reactor::ring) fn session<'p>(
        state: Session<T, Canary<L>>,
        primary: P,
        slot: slot::raw::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        Self::closed(state.try_close(), primary, Pending::Session, slot)
    }

    pub(in crate::reactor::ring) fn receive<'p>(
        state: Session<T, Canary<L>, owned::Occupied>,
        stopped: Stopped<State<(), Identity<T>>, P>,
        slot: slot::raw::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        Self::pending(state, stopped, Pending::Cancel, Pending::Receive, slot)
    }

    pub(in crate::reactor::ring) fn socket<'p>(
        state: Session<T, Canary<L>, Direct>,
        primary: P,
        slot: slot::raw::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        Self::closed(state.try_close(), primary, Pending::Socket, slot)
    }

    pub(in crate::reactor::ring) fn option<'p>(
        state: Session<T, Canary<L>, Direct>,
        stopped: Stopped<State<(), Identity<T>>, P>,
        slot: slot::raw::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        Self::pending(state, stopped, Pending::Option, Pending::Socket, slot)
    }

    fn closed<'p, S>(
        result: Result<(), S>,
        primary: P,
        retain: impl FnOnce(S) -> Pending<T, L>,
        slot: slot::raw::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        let state = match result {
            Ok(()) => return Ok(primary),
            Err(state) => state,
        };
        Err(slot.insert(Resources::from(Self {
            primary,
            state: retain(state),
        })))
    }

    fn pending<'p, S: Into<cleanup::Pending>, F>(
        state: Session<T, S, F>,
        stopped: Stopped<State<(), Identity<T>>, P>,
        active: impl FnOnce(Stopped<Retained<T, F>, ProbeFault<T>>) -> Pending<T, L>,
        closed: impl FnOnce(Closed<Session<T, cleanup::Pending, F>>) -> Pending<T, L>,
        slot: slot::raw::Vacant<'p, Resources<T, L, P>>,
    ) -> Stored<'p, T, L, P> {
        let Stopped {
            state: phase,
            cause: primary,
        } = stopped;
        let mut state = state.into_pending();
        if let State::Active(probe) = phase
            && let Err(failure) = wait::cancel_active(state.ring(), probe)
        {
            let state = active(failure.map(|phase| match phase {
                State::Idle(()) => State::Idle(state),
                State::Active(probe) => State::Active(Waiting { state, probe }),
            }));
            return Err(slot.insert(Resources::from(Self { primary, state })));
        }
        Self::closed(state.try_close(), primary, closed, slot)
    }
}
