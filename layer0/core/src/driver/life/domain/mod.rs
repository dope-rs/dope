use std::{convert::Infallible, os::fd};

use dope_sys::{
    engine::{self, register, shutdown},
    io::{Close as _, reactor::event},
    probe::Stopped,
};
use o3::{
    base::cell::region,
    buffer::storage::provided::{self, native},
    mem::slot::Occupied,
};

use crate::{
    Engine,
    driver::{self, Seed, life, retained::flight, settings, storage},
    executor,
};

/// The unstarted generation: one driver with the single source it retains.
pub struct Generation<'place, Q = ()>(Occupied<'place, Parts<Q>>);

type Parts<Q> = (
    native::raw::Retained<Engine, driver::ReceiveArena>,
    (flight::Arena, register::Owner<Q>),
);

/// Uninitialized storage for one generation or its unfinished native recovery.
#[repr(transparent)]
pub struct Place<Q = ()>(engine::Recovery<crate::Resources, crate::Released, Parts<Q>>);

impl<Q> Default for Place<Q> {
    fn default() -> Self {
        Self(engine::Recovery::default())
    }
}

pub(crate) mod sealed;

pub struct Access(());

type Outcome<T, E, Q> = Result<T, Error<E, T, Q>>;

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
        sealed::run(
            self,
            &mut (),
            report,
            |provided::Roots(()), core, domains, seed| core.run_storage(plan, op, domains, seed),
        )
    }

    pub fn scope<'env, A, I, F, R, Report, D>(
        self,
        arenas: &'env mut A,
        input: I,
        body: F,
        report: &mut Report,
    ) -> Outcome<R, Infallible, Q>
    where
        A: provided::Arenas,
        Q: 'env,
        D: Default + 'env,
        I: 'env,
        F: 'env
            + for<'d> FnOnce(
                I,
                provided::Roots<'d, A>,
                &mut life::Core<'env, 'd, Q, Report>,
                &'d mut D,
                region::Seed<'d, ((), ())>,
            ) -> R,
        Report: event::Report<Event = crate::Reported>,
    {
        sealed::run(self, arenas, report, |roots, mut core, domains, seed| {
            let result = body(input, roots, &mut core, domains, seed);
            (Ok(result), core.retire())
        })
    }
}

/// Storage and generation-finalization failures preserved without erasure.
pub enum Error<E, T, Q = ()> {
    Storage(E),
    Retired {
        result: Result<T, E>,
        failure: life::Failure,
    },
    Close(Closing<E, T, Q>),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure {
    Retired(life::Failure),
    Close {
        unmap: crate::Unmap,
        retired: Option<life::Failure>,
    },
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
        self.diagnostic().0
    }

    pub fn diagnostic(&self) -> (Cause<&E>, Option<&T>) {
        let (result, failure) = match self {
            Self::Storage(error) => return (Cause::Storage(error), None),
            Self::Retired { result, failure } => (result, Failure::Retired(*failure)),
            Self::Close(state) => (
                state.result(),
                Failure::Close {
                    unmap: state.failure(),
                    retired: state.retired,
                },
            ),
        };
        let (storage, output) = match result {
            Ok(value) => (None, Some(value)),
            Err(error) => (Some(error), None),
        };
        (Cause::Close { storage, failure }, output)
    }

    pub fn map_storage<U>(self, map: impl FnOnce(E) -> U) -> Error<U, T, Q> {
        match self {
            Self::Storage(error) => Error::Storage(map(error)),
            Self::Retired { result, failure } => Error::Retired {
                result: result.map_err(map),
                failure,
            },
            Self::Close(state) => Error::Close(Closing {
                result: state.result.map_err(map),
                stopped: state.stopped,
                retired: state.retired,
            }),
        }
    }
}

impl<T, Q> Error<Infallible, T, Q> {
    pub fn failure(&self) -> Failure {
        match self.cause() {
            Cause::Storage(never) => match *never {},
            Cause::Close { failure, .. } => failure,
        }
    }

    pub fn output(&self) -> &T {
        let result = match self {
            Self::Storage(never) => match *never {},
            Self::Retired { result, .. } => result,
            Self::Close(state) => state.result(),
        };
        match result {
            Ok(value) => value,
            Err(never) => match *never {},
        }
    }
}

/// Generation result and source retained until backend teardown completes.
pub struct Closing<E, T, Q> {
    result: Result<T, E>,
    stopped: Stopped<Q, crate::Stopped>,
    retired: Option<life::Failure>,
}

impl<'p> Generation<'p> {
    pub fn try_new(
        config: settings::Config,
        place: &'p mut Place,
    ) -> Result<Self, executor::Error<'p>> {
        sealed::open(&config, (), ((), ()), place)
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
        sealed::open(&config, seed, (source, interest), place)
    }
}

impl<E, T, Q> Closing<E, T, Q> {
    pub(super) fn finish(
        result: Result<T, E>,
        source: Q,
        closed: Result<(), crate::Stopped>,
        retired: Option<life::Failure>,
    ) -> Outcome<T, E, Q> {
        match stopped(source, closed) {
            None => match retired {
                Some(failure) => Err(Error::Retired { result, failure }),
                None => result.map_err(Error::Storage),
            },
            Some(stopped) => Err(Error::Close(Self {
                result,
                retired,
                stopped,
            })),
        }
    }

    pub fn result(&self) -> &Result<T, E> {
        &self.result
    }

    pub fn failure(&self) -> crate::Unmap {
        shutdown::Cleanup::failure(&self.stopped.cause)
    }

    pub fn retired(&self) -> Option<life::Failure> {
        self.retired
    }

    pub fn try_close(self) -> Outcome<T, E, Q> {
        let (source, closed) = retry(self.stopped);
        Self::finish(self.result, source, closed, self.retired)
    }
}

fn stopped<Q, C>(state: Q, closed: Result<(), C>) -> Option<Stopped<Q, C>> {
    let cause = closed.err()?;
    Some(Stopped { state, cause })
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
        failure: Failure,
    },
}

impl<E> Cause<E> {
    /// Projects only the storage cause; generation output and retry owners stay borrowed.
    pub fn map_storage<U>(self, map: impl FnOnce(E) -> U) -> Cause<U> {
        match self {
            Self::Storage(error) => Cause::Storage(map(error)),
            Self::Close { storage, failure } => Cause::Close {
                storage: storage.map(map),
                failure,
            },
        }
    }
}
