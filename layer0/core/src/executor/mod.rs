use dope_sys::io::reactor::event;
use std::{convert, marker, num::NonZero, ops::ControlFlow};

use crate::driver::{
    Driver,
    life::{self, creation, domain},
    result, settings,
    settings::errors,
    storage,
};

use crate::{dope_sys::engine::register, driver::schedule::ready::wake::store::Slot};

use o3::base::marker::ThreadBound;

pub mod boot;
pub mod drain;
pub mod drive;
pub mod raw;
pub mod root;
pub mod session;
pub mod task;
#[doc(hidden)]
pub mod work;
/// Lifecycle behavior selected by an executor's shutdown source.
pub trait Startup<Q = Self>: Sized {
    type Error;
    type Target;
    const INTEREST: register::Interest = register::Interest::Readable;

    /// Publishes installation readiness or preserves its exact notification failure.
    fn installed(&self) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Observes the registered shutdown source becoming ready.
    fn observed(&self, _request: Requested<Q>) -> ControlFlow<()> {
        ControlFlow::Break(())
    }

    /// Borrows the existing owner that receives installation failures.
    fn target(&self) -> Option<&Self::Target> {
        None
    }

    /// Records installation failure before native cleanup.
    fn failed(target: &Self::Target);
}

impl Startup for () {
    type Error = convert::Infallible;
    type Target = convert::Infallible;

    fn failed(target: &Self::Target) {
        match *target {}
    }
}

impl<Q: Startup> Startup<Q> for (&Q, &Slot<'_>) {
    type Error = Q::Error;
    type Target = convert::Infallible;
    const INTEREST: register::Interest = Q::INTEREST;

    fn observed(&self, request: Requested<Q>) -> ControlFlow<()> {
        let _ = self.0.observed(request);
        self.1.wake_once();
        ControlFlow::Continue(())
    }

    fn failed(target: &Self::Target) {
        match *target {}
    }
}

pub(crate) fn failed<Q: Startup>(source: &Q) {
    if let Some(target) = source.target() {
        Q::failed(target);
    }
}

#[must_use]
pub struct Requested<Q>(marker::PhantomData<(fn(Q) -> Q, ThreadBound)>);

impl<Q> Requested<Q> {
    pub(crate) const fn new() -> Self {
        Self(marker::PhantomData)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InstallError<E = convert::Infallible> {
    Claim(errors::Claim),
    Coordinators { count: NonZero<usize>, limit: usize },
    CoordinatorCountOverflow,
    Startup(E),
}

impl<E> From<errors::Claim> for InstallError<E> {
    fn from(error: errors::Claim) -> Self {
        Self::Claim(error)
    }
}

/// Failure to construct an executor and its optional shutdown source.
pub enum Error {
    Driver(result::CreateError),
    Shutdown(domain::Register),
}

impl Error {
    pub fn kind(&self) -> Kind<'_> {
        match self {
            Self::Driver(error) => Kind::Driver(error.kind()),
            Self::Shutdown(error) => Kind::Shutdown(error),
        }
    }
}

impl From<result::CreateError> for Error {
    fn from(error: result::CreateError) -> Self {
        Self::Driver(error)
    }
}

impl From<domain::Register> for Error {
    fn from(error: domain::Register) -> Self {
        Self::Shutdown(error)
    }
}

#[derive(Debug)]
pub enum Kind<'a> {
    Driver(result::CreateKind<'a>),
    Shutdown(&'a domain::Register),
}

pub trait Build: Sized {
    type Shutdown: Startup;

    fn try_build(
        self,
        config: settings::Config,
    ) -> Result<domain::Generation<Self::Shutdown>, Error>;

    fn try_run<'env, S, I, F, R, Report>(
        self,
        config: settings::Config,
        plan: S,
        input: I,
        report: &'env mut Report,
        body: F,
    ) -> Result<R, creation::Error<S, I, F, R, Self::Shutdown>>
    where
        Self::Shutdown: 'env,
        S: storage::Build + 'env,
        I: 'env,
        F: 'env
            + for<'life, 'p, 'd> FnOnce(
                I,
                storage::Loan<'life, 'p, 'd, S>,
                &mut life::Core<'env, 'd, Self::Shutdown, Report>,
            ) -> R,
        Report: event::Report<Event = crate::Reported>,
    {
        let native = match self.try_build(config) {
            Ok(native) => native,
            Err(cause) => {
                return Err(creation::Error::Create {
                    cause,
                    operation: (body, input, plan),
                });
            }
        };
        native
            .try_run(plan, input, body, report)
            .map_err(creation::Error::Domain)
    }
    fn run<'env, S, I, F, R, Report, T>(
        self,
        config: settings::Config,
        plan: S,
        input: I,
        report: &'env mut Report,
        body: F,
        finish: impl for<'cause> FnOnce(Result<R, creation::Cause<'cause, &'cause S::Error>>) -> T,
    ) -> T
    where
        Self::Shutdown: 'env,
        S: storage::Build + 'env,
        I: 'env,
        F: 'env
            + for<'life, 'p, 'd> FnOnce(
                I,
                storage::Loan<'life, 'p, 'd, S>,
                &mut life::Core<'env, 'd, Self::Shutdown, Report>,
            ) -> R,
        Report: event::Report<Event = crate::Reported>,
    {
        match self.try_run(config, plan, input, report, body) {
            Ok(output) => finish(Ok(output)),
            Err(error) => finish(Err(error.cause())),
        }
    }
}

impl Build for () {
    type Shutdown = ();

    fn try_build(self, config: settings::Config) -> Result<domain::Generation, Error> {
        Ok(domain::Generation::new(Driver::try_new(config)?))
    }
}
