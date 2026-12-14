use crate::reactor::register::owned;
use dope_sys::{
    io::{Close, reactor::complete},
    kernel,
    probe::{State, Stopped, cleanup::Failure},
    ring::map::{Storage, Unmap},
};
use o3::mem::slot;

use crate::{
    Observed, Probe, ProbeFault, Ring, error,
    reactor::{
        Held,
        buffers::{cleanup, probe::Canary},
        ring::{self, Session, Stage, Stored, session::Direct, teardown::Resources, wait},
    },
};

type Closed<S> = <S as Close>::State;
type Error<T> = Failure<Storage<kernel::Errno<error::Unmap>>, ProbeFault<T>>;
type Retained<T, F> = Stage<T, cleanup::Pending, F>;
pub(in crate::reactor::ring) struct Recovery<T: complete::Token, P> {
    primary: P,
    state: Pending<T>,
}

enum Pending<T: complete::Token> {
    File(Held<ring::Closing<T>, owned::Occupied>),
    Session(Closed<Session<T, Canary>>),
    Receive(Closed<Session<T, Canary, owned::Occupied>>),
    Socket(Closed<Session<T, Canary, Direct>>),
    Option(Stopped<Retained<T, Direct>, ProbeFault<T>>),
    Cancel(Stopped<Retained<T, owned::Occupied>, ProbeFault<T>>),
}

impl<T: complete::Token, P: Copy> Recovery<T, P> {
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
        result: Result<(), Held<ring::Closing<T>, owned::Occupied>>,
        primary: P,
        slot: slot::Vacant<'p, Resources<T, P>>,
    ) -> Stored<'p, T, P> {
        Self::closed(result.map_err(Pending::File), primary, slot)
    }

    pub(in crate::reactor::ring) fn session<'p>(
        state: Session<T, Canary>,
        primary: P,
        slot: slot::Vacant<'p, Resources<T, P>>,
    ) -> Stored<'p, T, P> {
        Self::closed(state.try_close().map_err(Pending::Session), primary, slot)
    }

    pub(in crate::reactor::ring) fn receive<'p>(
        (mut state, phase): Retained<T, owned::Occupied>,
        observed: Option<Observed<T>>,
        primary: P,
        slot: slot::Vacant<'p, Resources<T, P>>,
    ) -> Stored<'p, T, P> {
        let result = match Self::cancel(state.ring(), phase, observed) {
            Ok(()) => state.try_close().map_err(Pending::Receive),
            Err(failure) => Err(Pending::Cancel(Stopped {
                state: (state, failure.state),
                cause: failure.cause,
            })),
        };
        Self::closed(result, primary, slot)
    }

    pub(in crate::reactor::ring) fn socket<'p>(
        state: Session<T, Canary, Direct>,
        primary: P,
        slot: slot::Vacant<'p, Resources<T, P>>,
    ) -> Stored<'p, T, P> {
        Self::closed(state.try_close().map_err(Pending::Socket), primary, slot)
    }

    pub(in crate::reactor::ring) fn option<'p>(
        (mut state, phase): Retained<T, Direct>,
        observed: Option<Observed<T>>,
        primary: P,
        slot: slot::Vacant<'p, Resources<T, P>>,
    ) -> Stored<'p, T, P> {
        let result = match Self::cancel(state.ring(), phase, observed) {
            Ok(()) => state.try_close().map_err(Pending::Socket),
            Err(failure) => Err(Pending::Option(Stopped {
                state: (state, failure.state),
                cause: failure.cause,
            })),
        };
        Self::closed(result, primary, slot)
    }

    pub(in crate::reactor::ring) fn advance<'p>(
        self,
        slot: slot::Vacant<'p, Resources<T, P>>,
    ) -> Stored<'p, T, P> {
        let Self { primary, state } = self;
        let result = match state {
            Pending::File(state) => state.retry().map_err(Pending::File),
            Pending::Session(state) => state.retry().map_err(Pending::Session),
            Pending::Receive(state) => state.retry().map_err(Pending::Receive),
            Pending::Socket(state) => state.retry().map_err(Pending::Socket),
            Pending::Option(stopped) => {
                return Self::option(stopped.state, stopped.cause.unread(), primary, slot);
            }
            Pending::Cancel(stopped) => {
                return Self::receive(stopped.state, stopped.cause.unread(), primary, slot);
            }
        };
        Self::closed(result, primary, slot)
    }

    fn closed<'p>(
        result: Result<(), Pending<T>>,
        primary: P,
        slot: slot::Vacant<'p, Resources<T, P>>,
    ) -> Stored<'p, T, P> {
        match result {
            Ok(()) => Ok(primary),
            Err(state) => Err(slot.insert(Resources::from(Self { primary, state }))),
        }
    }

    fn cancel(
        ring: &mut Ring<T>,
        phase: State<(), Probe>,
        observed: Option<Observed<T>>,
    ) -> wait::Cancelled<T> {
        let State::Active(probe) = phase else {
            return Ok(());
        };
        if let Some(reported) = observed {
            wait::acknowledge(ring, probe, reported).map_err(|cause| Stopped {
                state: phase,
                cause,
            })?;
        }
        wait::cancel_active(ring, probe)
    }
}
