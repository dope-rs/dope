use std::{borrow::BorrowMut, convert::Infallible, os::fd};

use dope_sys::{
    engine::{self, register, shutdown},
    io::{Close as _, reactor::event},
    probe::Stopped,
};
use o3::{base::cell::region, buffer::storage::provided, mem::slot::Occupied};

use crate::{
    Engine,
    driver::{self, Seed, life, retained::flight, settings, storage},
    executor,
};

/// The unstarted generation: one driver with the single source it retains.
pub struct Generation<'place, Q = ()>(Occupied<'place, Parts<Q>>);

type Parts<Q> = (
    Engine,
    (flight::Arena, (driver::ReceiveArena, register::Owner<Q>)),
);

/// Uninitialized storage for one generation or its unfinished native recovery.
#[repr(transparent)]
pub struct Place<Q = ()>(engine::raw::Recovery<crate::Resources, crate::Released, Parts<Q>>);

impl<Q> Default for Place<Q> {
    fn default() -> Self {
        Self(engine::raw::Recovery::default())
    }
}

pub mod launch;
pub(crate) mod sealed;

type Outcome<T, E, Q = (), F = Infallible> = Result<T, Error<E, T, Q, F>>;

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

    /// Lends application storage until this generation ends all native access.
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
pub enum Error<E, T, Q = (), F = Infallible> {
    Storage(E),
    Close(Closing<E, T, Q, F>),
    Retired { result: Result<T, E>, failure: F },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Failure<F = Infallible> {
    Close {
        unmap: crate::Unmap,
        retired: Option<F>,
    },
    Retired(F),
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

impl<E, T, Q, F: Copy> Error<E, T, Q, F> {
    /// Borrows all failures while retaining the application output and retry ownership.
    pub fn cause(&self) -> Cause<&E, F> {
        match self {
            Self::Storage(error) => Cause::Storage(error),
            Self::Close(state) => Cause::Close {
                storage: state.result.as_ref().err(),
                failure: Failure::Close {
                    unmap: state.failure(),
                    retired: state.retired(),
                },
            },
            Self::Retired { result, failure } => Cause::Close {
                storage: result.as_ref().err(),
                failure: Failure::Retired(*failure),
            },
        }
    }

    pub fn map_storage<U>(self, map: impl FnOnce(E) -> U) -> Error<U, T, Q, F> {
        match self {
            Self::Storage(error) => Error::Storage(map(error)),
            Self::Close(state) => Error::Close(state.map_storage(map)),
            Self::Retired { result, failure } => Error::Retired {
                result: result.map_err(map),
                failure,
            },
        }
    }
}

impl<T, Q, F: Copy> Error<Infallible, T, Q, F> {
    pub fn failure(&self) -> Failure<F> {
        match self.cause() {
            Cause::Storage(never) => match *never {},
            Cause::Close { failure, .. } => failure,
        }
    }

    pub fn output(&self) -> &T {
        let result = match self {
            Self::Storage(never) => match *never {},
            Self::Close(state) => state.result(),
            Self::Retired { result, .. } => result,
        };
        match result {
            Ok(value) => value,
            Err(never) => match *never {},
        }
    }
}

/// Generation result and source retained until backend teardown completes.
pub struct Closing<E, T, Q, F = Infallible> {
    result: Result<T, E>,
    stopped: Stopped<Q, crate::Stopped>,
    retired: Option<F>,
}

impl<'p> Generation<'p> {
    pub fn try_new(
        config: settings::Config,
        place: &'p mut Place,
    ) -> Result<Self, executor::Error<'p>> {
        sealed::open(&config, (), ((), ()), place)
    }

    pub fn try_seed(
        config: settings::Config,
        seed: Seed,
        place: &'p mut Place,
    ) -> Result<Self, executor::Error<'p>> {
        sealed::open(&config, seed, ((), ()), place)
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
    ) -> Outcome<T, E, Q> {
        Self::settle(result, source, closed, None)
    }
}

impl<E, T, Q, F> Closing<E, T, Q, F> {
    pub(super) fn retire(
        result: Result<T, E>,
        source: Q,
        closed: Result<(), crate::Stopped>,
        mut retired: Option<F>,
    ) -> Outcome<T, E, Q, F>
    where
        F: BorrowMut<life::Failure>,
    {
        if let (Some(failure), Err(cause)) = (&mut retired, &closed) {
            failure.borrow_mut().release = Some(shutdown::Cleanup::failure(cause));
        }
        Self::settle(result, source, closed, retired)
    }

    fn settle(
        result: Result<T, E>,
        source: Q,
        closed: Result<(), crate::Stopped>,
        retired: Option<F>,
    ) -> Outcome<T, E, Q, F> {
        match Stopped::attach(source, closed) {
            Ok(_) => match retired {
                Some(failure) => Err(Error::Retired { result, failure }),
                None => result.map_err(Error::Storage),
            },
            Err(stopped) => Err(Error::Close(Self {
                result,
                stopped,
                retired,
            })),
        }
    }

    pub fn map_storage<U>(self, map: impl FnOnce(E) -> U) -> Closing<U, T, Q, F> {
        Closing {
            result: self.result.map_err(map),
            stopped: self.stopped,
            retired: self.retired,
        }
    }

    pub fn result(&self) -> &Result<T, E> {
        &self.result
    }

    pub fn failure(&self) -> crate::Unmap {
        shutdown::Cleanup::failure(&self.stopped.cause)
    }

    pub fn retired(&self) -> Option<F>
    where
        F: Copy,
    {
        self.retired
    }

    pub fn try_close(self) -> Outcome<T, E, Q, F> {
        let (source, closed) = retry(self.stopped);
        Self::settle(self.result, source, closed, self.retired)
    }
}

fn retry<Q, C: shutdown::Cleanup>(stopped: Stopped<Q, C>) -> (Q, Result<(), C>) {
    let (owner, _) = stopped.cause.recover().into_parts();
    (stopped.state, owner.try_close())
}

/// Every native cause borrowed without taking the stored application output or source.
#[derive(Debug)]
pub enum Cause<E, F = Infallible> {
    Storage(E),
    Close {
        storage: Option<E>,
        failure: Failure<F>,
    },
}

impl<E, F> Cause<E, F> {
    /// Projects only the storage cause; generation output and retry owners stay borrowed.
    pub fn map_storage<U>(self, map: impl FnOnce(E) -> U) -> Cause<U, F> {
        match self {
            Self::Storage(error) => Cause::Storage(map(error)),
            Self::Close { storage, failure } => Cause::Close {
                storage: storage.map(map),
                failure,
            },
        }
    }
}
