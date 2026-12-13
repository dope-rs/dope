use dope_sys::{io::reactor::event::Report, memory::Cleanup};
use o3::mem::slot::Occupied;
use std::{convert, marker, num::NonZero, ops::ControlFlow, os::fd, pin::Pin};

use crate::driver::{
    life::{self, Lifecycle, domain, finish::Finish},
    result,
    route::{self, kind::Any},
    schedule, settings,
    settings::errors,
};
use crate::io::event::Dispatch;

use crate::{dope_sys::engine::register, driver::schedule::ready::wake::store::Slot};

pub mod boot;
pub mod drain;
pub mod drive;
pub mod raw;
pub mod root;
pub mod session;
pub mod signal;
#[doc(hidden)]
pub mod work;

pub trait Channel: route::Selection {
    const ROUTES: settings::Routes;
}

impl<ID: route::App> Channel for marker::PhantomData<ID> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
}

impl Channel for convert::Infallible {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
}

#[repr(transparent)]
pub struct Stage<'a, 'd, T, const INSTALL: bool>(Pin<&'a mut T>, crate::LocalMarker<&'d ()>);

impl<'a, 'd, T> Stage<'a, 'd, T, true> {
    fn installed(app: Pin<&'a mut T>, _: &life::Install<'_, 'd>) -> Self {
        Self(app, marker::PhantomData)
    }
}

impl<'a, T, const INSTALL: bool> Stage<'a, '_, T, INSTALL> {
    pub fn inspect(self) -> Pin<&'a T> {
        self.0.into_ref()
    }
}

pub enum Phase {
    Installed,
    Parked,
    Released,
    Stopping,
    Finished,
}

pub trait Monitor {
    fn record(&self, phase: Phase);
}

impl Monitor for convert::Infallible {
    fn record(&self, _: Phase) {
        match *self {}
    }
}

fn notify<'d, T: Observer<'d>>(this: Pin<&T>, phase: Phase) {
    if let Some(monitor) = T::monitor(this) {
        monitor.record(phase);
    }
}

pub trait Observer<'d>: Sized {
    type Scope: Channel;

    const WAKE: Option<route::Id> = None;
    const PARK: bool = false;
    const COORDS: usize = 0;
    const WATCHDOG: bool = false;
    const CLAIM: settings::Routes = settings::Routes::EMPTY;

    fn monitor(_: Pin<&Self>) -> Option<&impl Monitor> {
        None::<&convert::Infallible>
    }

    fn installed(this: Stage<'_, 'd, Self, true>) {
        notify(this.inspect(), Phase::Installed);
    }

    fn parked<'i>(
        this: Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: session::Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        notify(this, Phase::Parked);
    }

    fn waiting<const STOP: bool>(
        _: Pin<&Self>,
        _: raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    fn ended(this: Stage<'_, 'd, Self, false>) {
        notify(this.inspect(), Phase::Released);
    }

    fn stopping(
        this: Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        notify(this, Phase::Stopping);
    }

    fn wake(_: Pin<&Self>, _: route::Erased<'d, Any>) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    fn activated(
        this: Pin<&Self>,
        target: route::Erased<'d, Any>,
        _: schedule::Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> ControlFlow<()> {
        Self::wake(this, target)
    }

    fn receive<'event>(
        _: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        ControlFlow::Break(event)
    }

    fn delivered<'event, 'i>(
        this: Pin<&Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut Lifecycle<'d, impl Report<Event = crate::Reported>>,
        _: session::Permit<'i, 'd>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>>
    where
        Self: 'i,
    {
        Self::receive(this, event)
    }

    fn finished(
        this: Pin<&mut Self>,
        _: &mut Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        notify(this.into_ref(), Phase::Finished);
    }
}

impl Observer<'_> for () {
    type Scope = convert::Infallible;
}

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

impl<E> From<raw::ParkError> for InstallError<E> {
    fn from(error: raw::ParkError) -> Self {
        match error {
            raw::ParkError::Overflow => Self::CoordinatorCountOverflow,
            raw::ParkError::Excess(count) => Self::Coordinators {
                count,
                limit: schedule::LIMIT,
            },
        }
    }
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

impl Error<'_> {
    pub fn kind(&self) -> Kind<'_> {
        match self {
            Self::Refused(error) => Kind::Refused(error),
            Self::Cleanup(state) => retained(&**state, Kind::Cleanup),
            Self::Release(state) => retained(&**state, Kind::Release),
        }
    }
}

fn retained<'a, P, R: Cleanup<P>>(
    state: &R,
    kind: impl FnOnce(P, R::Error) -> Kind<'a>,
) -> Kind<'a> {
    kind(state.primary(), state.failure())
}

impl From<result::Refused> for Error<'_> {
    fn from(cause: result::Refused) -> Self {
        Self::Refused(cause)
    }
}

#[derive(Debug)]
pub enum Kind<'a> {
    Refused(&'a result::Refused),
    Cleanup(
        crate::Primary,
        <crate::Resources as Cleanup<crate::Primary>>::Error,
    ),
    Release(
        crate::ReleasePrimary,
        <crate::Released as Cleanup<crate::ReleasePrimary>>::Error,
    ),
}

pub trait Build: Sized {
    type Shutdown: Startup;

    fn try_build<'p>(
        self,
        config: settings::Config,
        place: &'p mut domain::Place<Self::Shutdown>,
    ) -> Result<domain::Generation<'p, Self::Shutdown>, Error<'p>>;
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
