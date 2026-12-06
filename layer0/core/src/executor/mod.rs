use dope_sys::{io::reactor::event, memory::Cleanup};
use o3::mem::slot::Occupied;
use std::{convert, marker, num::NonZero, ops::ControlFlow, os::fd};

use crate::driver::{
    life::{self, creation, domain},
    result, settings,
    settings::errors,
    storage,
};

use crate::{dope_sys::engine::register, driver::schedule::ready::wake::store::Slot};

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
pub struct Requested<Q>(crate::LocalMarker<Q>);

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

/// A terminal refusal or the sole owner of an incomplete native cleanup.
pub enum Error<'p> {
    Refused(result::Refused),
    Cleanup(Occupied<'p, crate::Resources>),
    Release(Occupied<'p, crate::Released>),
}

impl<E> Error<'_>
where
    crate::Resources: Cleanup<storage::Failure, Error = E>,
    storage::Failure: From<E>,
{
    pub fn kind(&self) -> Kind<'_> {
        match self {
            Self::Refused(error) => Kind::Refused(error),
            Self::Cleanup(state) => Kind::Cleanup {
                primary: state.primary(),
                cleanup: storage::Failure::from(Cleanup::<storage::Failure>::failure(&**state)),
            },
            Self::Release(state) => release_kind::<crate::ReleasePrimary, _>(&**state),
        }
    }
}

fn release_kind<P, R: Cleanup<P>>(state: &R) -> Kind<'_>
where
    storage::Removal: From<P>,
    storage::Mapping: From<R::Error>,
{
    Kind::Release {
        primary: state.primary().into(),
        cleanup: state.failure().into(),
    }
}

impl From<result::Refused> for Error<'_> {
    fn from(cause: result::Refused) -> Self {
        Self::Refused(cause)
    }
}

#[derive(Debug)]
pub enum Kind<'a> {
    Refused(&'a result::Refused),
    Cleanup {
        primary: storage::Failure,
        cleanup: storage::Failure,
    },
    Release {
        primary: storage::Removal,
        cleanup: storage::Mapping,
    },
}

pub trait Build: Sized {
    type Shutdown: Startup;

    fn try_build<'p>(
        self,
        config: settings::Config,
        place: &'p mut domain::Place<Self::Shutdown>,
    ) -> Result<domain::Generation<'p, Self::Shutdown>, Error<'p>>;

    fn run<'env, S, I, F, R, Report, T>(
        self,
        config: settings::Config,
        plan: S,
        input: I,
        report: &mut Report,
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
        let mut place = domain::Place::default();
        let native = match self.try_build(config, &mut place) {
            Ok(native) => native,
            Err(cause) => return finish(Err(creation::Cause::Create(cause.kind()))),
        };
        match native.try_run(plan, input, body, report) {
            Ok(value) => finish(Ok(value)),
            Err(error) => finish(Err(creation::Cause::Domain(
                error.cause().map_storage(|rejected| &rejected.cause),
            ))),
        }
    }
}

/// A descriptor registered directly at startup with no terminal failure target.
pub trait Source: Startup<Target = convert::Infallible> + fd::AsFd {
    const INTEREST: register::Interest = register::Interest::Readable;
}

impl<Q: Source> Build for Q {
    type Shutdown = Self;

    fn try_build<'p>(
        self,
        config: settings::Config,
        place: &'p mut domain::Place<Q>,
    ) -> Result<domain::Generation<'p, Q>, Error<'p>> {
        domain::Generation::try_bind(config, (), self, Self::INTEREST, place)
    }
}

impl Build for () {
    type Shutdown = ();

    fn try_build<'p>(
        self,
        config: settings::Config,
        place: &'p mut domain::Place,
    ) -> Result<domain::Generation<'p>, Error<'p>> {
        domain::Generation::try_new(config, place)
    }
}
