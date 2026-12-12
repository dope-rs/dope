use std::{convert::Infallible, mem, os::fd};

use dope_sys::{
    engine::{self, register, shutdown},
    io::{Close as _, reactor::event},
    probe::Stopped,
};
use o3::{base::cell::region, mem::slot::Occupied};

use crate::{
    Engine,
    driver::{self, Seed, life, retained::flight, settings, storage},
    executor,
};

/// The unstarted generation: one driver with the single source it retains.
pub struct Generation<'place, Q = ()>(Occupied<'place, Parts<Q>>);

type Parts<Q> = (
    Engine,
    (flight::Arena, (driver::ReceiveArena, raw::Source<Q>)),
);

/// Uninitialized storage for one generation or its unfinished native recovery.
pub union Place<Q = ()> {
    ready: mem::ManuallyDrop<mem::MaybeUninit<Parts<Q>>>,
    recovery: mem::ManuallyDrop<engine::raw::Recovery<crate::Resources, crate::Released>>,
}

impl<Q> Default for Place<Q> {
    fn default() -> Self {
        Self {
            recovery: mem::ManuallyDrop::new(engine::raw::Recovery::default()),
        }
    }
}

pub(crate) mod raw;

type Outcome<T, E, Q = ()> = Result<T, Error<E, T, Q>>;

impl<Q> Generation<'_, Q> {
    pub fn run<'env, S, I, F, R, Report, D>(
        self,
        plan: S,
        input: I,
        body: F,
        report: &mut Report,
    ) -> Outcome<R, Infallible, Q>
    where
        S: storage::Build<Error = Infallible> + 'env,
        Q: 'env,
        D: Default + 'env,
        I: 'env,
        F: 'env
            + for<'life, 'p, 'd> FnOnce(
                I,
                storage::Loan<'life, 'p, 'd, S>,
                &mut life::Core<'env, 'd, Q, Report>,
                &'d mut D,
                region::Seed<'d, ((), ())>,
            ) -> R,
        Report: event::Report<Event = crate::Reported>,
    {
        self.enter(plan, (input, body), report)
    }

    pub fn try_run<'env, S, I, F, R, Report, D>(
        self,
        plan: S,
        input: I,
        body: F,
        report: &mut Report,
    ) -> Outcome<R, Rejected<S::Error, (I, F)>, Q>
    where
        S: storage::Build + 'env,
        Q: executor::Startup + 'env,
        D: Default + 'env,
        I: 'env,
        F: 'env
            + for<'life, 'p, 'd> FnOnce(
                I,
                storage::Loan<'life, 'p, 'd, S>,
                &mut life::Core<'env, 'd, Q, Report>,
                &'d mut D,
                region::Seed<'d, ((), ())>,
            ) -> R,
        Report: event::Report<Event = crate::Reported>,
    {
        self.enter(plan, (input, body), report)
    }

    fn enter<'env, S, I, F, R, Report, D, E>(
        self,
        plan: S,
        op: (I, F),
        report: &mut Report,
    ) -> Outcome<R, E, Q>
    where
        S: storage::Build + 'env,
        Q: 'env,
        D: Default + 'env,
        I: 'env,
        E: Refuse<Q, (I, F), Cause = S::Error>,
        F: 'env
            + for<'life, 'p, 'd> FnOnce(
                I,
                storage::Loan<'life, 'p, 'd, S>,
                &mut life::Core<'env, 'd, Q, Report>,
                &'d mut D,
                region::Seed<'d, ((), ())>,
            ) -> R,
        Report: event::Report<Event = crate::Reported>,
    {
        raw::run(
            self,
            &mut (),
            report,
            |storage::Roots(()), core, domains, seed| {
                core.run_storage(plan, op, domains, seed)
            },
        )
    }

    /// Lends application storage until this generation ends all native access.
    pub fn scope<'env, A, I, F, R, Report, D>(
        self,
        arenas: &'env mut A,
        input: I,
        body: F,
        report: &mut Report,
    ) -> Outcome<R, Infallible, Q>
    where
        A: storage::raw::Arenas,
        Q: 'env,
        D: Default + 'env,
        I: 'env,
        F: 'env
            + for<'d> FnOnce(
                I,
                storage::Roots<'d, A>,
                &mut life::Core<'env, 'd, Q, Report>,
                &'d mut D,
                region::Seed<'d, ((), ())>,
            ) -> R,
        Report: event::Report<Event = crate::Reported>,
    {
        raw::run(self, arenas, report, |roots, mut core, domains, seed| {
            let result = body(input, roots, &mut core, domains, seed);
            (Ok(result), core.retire())
        })
    }
}

/// Storage and generation-finalization failures preserved without erasure.
pub enum Error<E, T, Q = ()> {
    Storage(E),
    Close(Closing<E, T, Q>),
}

/// Exact preflight failure paired with the operation that has not run.
pub struct Rejected<E, O> {
    pub cause: E,
    pub operation: O,
}

pub(super) trait Refuse<Q, Op>: Sized {
    type Cause;
    fn reject(source: &Q, cause: Self::Cause, op: Op) -> Self;
}

impl<Q, Op> Refuse<Q, Op> for Infallible {
    type Cause = Infallible;

    fn reject(_: &Q, cause: Infallible, _: Op) -> Self {
        cause
    }
}

impl<Q: executor::Startup, E, Op> Refuse<Q, Op> for Rejected<E, Op> {
    type Cause = E;

    fn reject(source: &Q, cause: E, op: Op) -> Self {
        executor::failed(source);
        Self {
            cause,
            operation: op,
        }
    }
}

impl<E, T, Q> Error<E, T, Q> {
    /// Borrows all failures while retaining the application output and retry ownership.
    pub fn cause(&self) -> Cause<&E> {
        match self {
            Self::Storage(error) => Cause::Storage(error),
            Self::Close(state) => Cause::Close {
                storage: state.result.as_ref().err(),
                failure: state.failure(),
            },
        }
    }

    pub fn map_storage<F>(self, map: impl FnOnce(E) -> F) -> Error<F, T, Q> {
        match self {
            Self::Storage(error) => Error::Storage(map(error)),
            Self::Close(state) => Error::Close(state.map_storage(map)),
        }
    }
}

impl<T, Q> Error<Infallible, T, Q> {
    pub fn failure(&self) -> crate::Unmap {
        match self {
            Self::Storage(never) => match *never {},
            Self::Close(state) => state.failure(),
        }
    }

    pub fn output(&self) -> &T {
        match self {
            Self::Storage(never) => match *never {},
            Self::Close(state) => match state.result() {
                Ok(value) => value,
                Err(never) => match *never {},
            },
        }
    }
}

/// Generation result and source retained until backend teardown completes.
pub struct Closing<E, T, Q> {
    result: Result<T, E>,
    stopped: Stopped<Q, <Engine as shutdown::Shutdown>::State>,
}

impl<'p> Generation<'p> {
    pub fn try_new(
        config: settings::Config,
        place: &'p mut Place,
    ) -> Result<Self, executor::Error<'p>> {
        raw::open(&config, (), (), (), place)
    }

    pub fn try_seed(
        config: settings::Config,
        seed: Seed,
        place: &'p mut Place,
    ) -> Result<Self, executor::Error<'p>> {
        raw::open(&config, seed, (), (), place)
    }
}

impl<'p, Q: fd::AsFd> Generation<'p, Q> {
    /// Registers the source. Pass an existing seed or `()` to acquire OS entropy.
    pub fn try_bind(
        config: settings::Config,
        seed: impl TryInto<Seed, Error: Into<crate::Errno>>,
        source: Q,
        interest: register::Interest,
        place: &'p mut Place<Q>,
    ) -> Result<Self, executor::Error<'p>> {
        raw::open(&config, seed, source, interest, place)
    }
}

trait Registration<Q> {
    fn source(self, owner: &Q) -> Option<register::Source<'_>>;
}

impl Registration<()> for () {
    fn source(self, _: &()) -> Option<register::Source<'_>> {
        None
    }
}

impl<Q: fd::AsFd> Registration<Q> for register::Interest {
    fn source(self, owner: &Q) -> Option<register::Source<'_>> {
        Some(register::Source {
            fd: owner.as_fd(),
            interest: self,
        })
    }
}

impl<E, T, Q> Closing<E, T, Q> {
    fn finish<C>(result: Result<T, E>, source: Q, closed: Result<(), C>) -> Outcome<T, E, Q>
    where
        Engine: shutdown::Shutdown<State = C>,
    {
        match closed {
            Ok(()) => result.map_err(Error::Storage),
            Err(cause) => Err(Error::Close(Self {
                result,
                stopped: Stopped {
                    state: source,
                    cause,
                },
            })),
        }
    }

    pub fn map_storage<F>(self, map: impl FnOnce(E) -> F) -> Closing<F, T, Q> {
        Closing {
            result: self.result.map_err(map),
            stopped: self.stopped,
        }
    }

    pub fn result(&self) -> &Result<T, E> {
        &self.result
    }

    pub fn failure(&self) -> crate::Unmap {
        shutdown::Cleanup::failure(&self.stopped.cause)
    }

    pub fn try_close(self) -> Outcome<T, E, Q> {
        let (source, closed) = retry(self.stopped);
        Self::finish(self.result, source, closed)
    }
}

fn retry<Q, C: shutdown::Cleanup>(stopped: Stopped<Q, C>) -> (Q, Result<(), C>) {
    let (owner, _) = stopped.cause.recover().into_parts();
    (stopped.state, owner.try_close())
}

/// Every native cause borrowed without taking the stored application output or source.
#[derive(Debug)]
pub enum Cause<E> {
    Storage(E),
    Close {
        storage: Option<E>,
        failure: crate::Unmap,
    },
}

impl<E> Cause<E> {
    /// Projects only the storage cause; generation output and retry owners stay borrowed.
    pub fn map_storage<F>(self, map: impl FnOnce(E) -> F) -> Cause<F> {
        match self {
            Self::Storage(error) => Cause::Storage(map(error)),
            Self::Close { storage, failure } => Cause::Close {
                storage: storage.map(map),
                failure,
            },
        }
    }
}
