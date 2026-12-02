use std::{convert, marker, num::NonZero, ops::ControlFlow};

use crate::driver::{
    life::{creation, domain},
    settings,
};

use o3::base::marker::ThreadBound;

pub mod boot;
pub mod create;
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
    const INTEREST: crate::dope_sys::engine::register::Interest =
        crate::dope_sys::engine::register::Interest::Readable;

    /// Publishes installation readiness or preserves its exact notification failure.
    fn installed(&self) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Observes the registered shutdown source becoming ready.
    fn observed(&self, _request: Requested<Q>) -> ControlFlow<()> {
        ControlFlow::Break(())
    }

    /// Records installation failure before native cleanup.
    fn failed(&self) {}
}

impl Startup for () {
    type Error = convert::Infallible;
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
    Claim(settings::errors::Claim),
    Coordinators { count: NonZero<usize>, limit: usize },
    CoordinatorCountOverflow,
    Startup(E),
}

impl<E> From<settings::errors::Claim> for InstallError<E> {
    fn from(error: settings::errors::Claim) -> Self {
        Self::Claim(error)
    }
}

pub trait Build: Sized {
    type Shutdown: Startup;

    fn try_build(
        self,
        config: settings::Config,
    ) -> Result<domain::Generation<Self::Shutdown>, create::Error>;
}

impl Build for () {
    type Shutdown = ();

    fn try_build(self, config: settings::Config) -> Result<domain::Generation, create::Error> {
        Ok(domain::Generation::new(creation::try_driver(config)?))
    }
}
