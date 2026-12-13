use std::{convert::Infallible, marker, ops::ControlFlow, pin};

use dope_sys::io::reactor::event;

use crate::{
    Errno,
    driver::{
        self,
        life::{self, domain::sealed::retire, finish::Ended},
        schedule::clock::Sample,
        settings::claim::Needs,
    },
    executor::{
        self, InstallError,
        drive::{self, clock},
        root,
    },
    topology::lending,
};

mod app;
mod error;

pub use app::App;
pub use error::Error;

pub struct Join(());

#[derive(Clone, Copy)]
pub struct Permit<'i, 'd: 'i>(crate::LocalMarker<(&'i (), &'d ())>);

impl<'i, 'd> Permit<'i, 'd> {
    pub(crate) const fn installed<D, Report, Q, S>(_: &App<'i, '_, 'd, D, Report, Q, S>) -> Self
    where
        D: executor::raw::Layout<'d>,
        S: lending::Project<D>,
    {
        Self(marker::PhantomData)
    }
}

impl<'d> Permit<'d, 'd> {
    pub const fn driver(_: driver::Reference<'d>) -> Self {
        Self(marker::PhantomData)
    }
}

const _: () = assert!(size_of::<Permit<'static, 'static>>() == 0);

#[derive(Debug)]
pub struct Shutdown {
    pub drive: drive::Error,
    pub disarm: Option<Errno>,
}

impl Shutdown {
    pub fn cause<X>(&self) -> Cause<'_, X> {
        Cause::Quiesce {
            drive: &self.drive,
            disarm: self.disarm,
        }
    }

    fn after(drive: Option<drive::Error>, disarm: Option<Errno>) -> Option<Self> {
        match drive {
            Some(drive) => Some(Self { drive, disarm }),
            None => disarm.map(|errno| Self {
                drive: drive::Error::TimerDisarm(errno),
                disarm: None,
            }),
        }
    }
}

mod sealed;
pub(in crate::executor::session) use sealed::Sealed;

pub trait Returned: Sealed + Sized {
    type Value<R>;
    type Retained<R>;

    fn closed<R, X>(output: R, shutdown: Option<Shutdown>) -> Outcome<R, X, Self>;
}

impl Returned for Mode<false> {
    type Value<R> = R;
    type Retained<R> = R;

    fn closed<R, X>(output: R, shutdown: Option<Shutdown>) -> Outcome<R, X, Self> {
        match shutdown {
            Some(Shutdown { drive, disarm }) => Err(Error::Quiesce {
                output,
                drive,
                disarm,
            }),
            None => Ok(output),
        }
    }
}

impl Returned for Mode<true> {
    type Value<R> = (R, Option<Shutdown>);
    type Retained<R> = Infallible;

    fn closed<R, X>(output: R, shutdown: Option<Shutdown>) -> Outcome<R, X, Self> {
        Ok((output, shutdown))
    }
}

/// Exact runtime failures borrowed independently of retained application output.
#[derive(Debug)]
pub enum Cause<'a, X = Infallible> {
    Drive(&'a drive::Error),
    Quiesce {
        drive: &'a drive::Error,
        disarm: Option<Errno>,
    },
    Install {
        cause: &'a InstallError<X>,
        disarm: Option<Errno>,
    },
}

pub struct Install<'i, 'env: 'd, 'd: 'i, Q: 'd, Report, H = (), S = ()> {
    core: &'i mut life::Core<'env, 'd, Q, Report>,
    head: H,
    start: Sample,
    source: S,
}

impl<'i, 'env, 'd, Q: executor::Startup, H, S, Report: event::Report<Event = crate::Reported>>
    Install<'i, 'env, 'd, Q, Report, H, S>
where
    H: lending::Head<'d>,
    S: clock::Origin<'d>,
{
    pub fn admit<E, R, C>(
        core: &'i mut life::Core<'env, 'd, Q, Report>,
        head: H,
        source: S,
    ) -> Result<Self, Retired<'i, 'd, H, E, R, C, Q>> {
        Self::start(core, head, source).map_err(|error| Completed {
            state: State::Clock(error),
            source: marker::PhantomData,
        })
    }

    fn start(
        core: &'i mut life::Core<'env, 'd, Q, Report>,
        head: H,
        source: S,
    ) -> Result<Self, drive::Error> {
        let start = clock::sample(core.driver_ref().clock(), source.start())?;
        Ok(Self {
            core,
            head,
            start,
            source,
        })
    }

    pub fn driver(&mut self) -> &mut driver::Local<'d> {
        self.core.driver()
    }

    pub fn reject<E, R, C>(self, error: E) -> Retired<'i, 'd, H, E, R, C, Q> {
        Completed {
            state: State::Rejected(error),
            source: marker::PhantomData,
        }
    }

    pub fn drive_until<A, W, E, T, C>(
        self,
        app: A,
        source: C,
        wait: W,
    ) -> Finished<'i, 'd, H, E, Driven<T, Q>, S, Q>
    where
        A: executor::raw::App<'d>,
        W: root::Root<'d>,
        W::Output: Into<T>,
        C: clock::Input<'d>,
    {
        self.with_app(app, |app| {
            app.drive_until(source, wait)
                .map(|exit| exit.map_break(Into::into))
        })
    }

    pub fn with_app<T, E, R, B>(
        self,
        app: T,
        run: impl for<'app> FnOnce(&mut App<'app, 'env, 'd, H::Joined<T>, Report, Q>) -> R,
    ) -> Finished<'i, 'd, H, E, R, S, Q, B>
    where
        T: executor::raw::App<'d>,
    {
        let Self {
            core,
            head,
            start,
            source,
        } = self;
        let (end, ended) = {
            let backing = pin::pin!(core.token.bind(executor::raw::Stored {
                app: head.join(app, Join(())),
                park: Default::default(),
            }));
            let (end, ended) =
                Self::execute::<T, R>(core.install(start, backing.as_ref()), source, run);
            (end, ended.unwrap_or_else(|cause| cause.terminate()))
        };
        let disarm = ended.complete(&mut core.lifecycle);
        Completed {
            state: State::Installed { end, disarm },
            source: marker::PhantomData,
        }
    }

    fn execute<T: executor::raw::App<'d>, R>(
        mut session: App<'_, 'env, 'd, H::Joined<T>, Report, Q>,
        source: S,
        run: impl for<'app> FnOnce(&mut App<'app, 'env, 'd, H::Joined<T>, Report, Q>) -> R,
    ) -> Retirement<H::Cursor, R, H::Time<S::Time>, Q::Error> {
        let admitted = 'admit: {
            let stored = session.core.token.pin_mut(session.stored).project();
            let owner = lending::Project::<H::Joined<T>>::exclusive(stored.app);
            if let Err(error) = executor::raw::App::admit(owner.as_ref(), &mut Needs::new()) {
                break 'admit Err(error.into());
            }
            if <H::Joined<T> as executor::raw::App<'d>>::PARK
                && let Err(error) =
                    executor::raw::Plan::prepare::<H::Joined<T>>(stored.park, owner.as_ref())
            {
                break 'admit Err(error.into());
            }
            Q::installed(session.core.source).map_err(executor::InstallError::Startup)
        };
        match admitted {
            Err(cause) => {
                executor::failed(session.core.source);
                let now = session.core.driver_ref().clock().now().into_raw();
                retire::shutdown(&mut session, Sample::new(now));
                (End::Refused(cause), retire::try_finish(session, true))
            }
            Ok(()) => {
                let output = run(&mut session);
                let source = source.close(session.core.driver_ref().clock());
                retire::shutdown(&mut session, clock::Time::start(source));
                match session.quiesce(source) {
                    Ok(()) => {
                        let plan = session
                            .core
                            .token
                            .borrow_pin(session.stored)
                            .project_ref()
                            .park;
                        let cursor = H::save::<T>(plan);
                        let ended = retire::try_finish(session, false);
                        (
                            End::Ready {
                                cursor,
                                output,
                                source: H::time(source),
                            },
                            ended,
                        )
                    }
                    Err(cause) => (
                        End::Forced { output, cause },
                        retire::try_finish(session, true),
                    ),
                }
            }
        }
    }
}

/// Only a unit root has no application backing to release on a refused stop.
pub(crate) fn run_empty<'d, Report: event::Report<Event = crate::Reported>, R>(
    core: &mut life::Core<'d, 'd, (), Report>,
    run: impl for<'app> FnOnce(&mut App<'app, 'd, 'd, (), Report>) -> R,
) -> (Result<R, Error<R>>, Option<life::Failure>) {
    let Install { core, start, .. } = match Install::start(core, (), ()) {
        Ok(install) => install,
        Err(error) => return (Err(error.into()), None),
    };
    let backing = pin::pin!(core.token.bind(executor::raw::Stored { app: (), park: () }));
    let (end, ended) = Install::<'_, 'd, 'd, (), Report>::execute::<(), R>(
        core.install(start, backing.as_ref()),
        (),
        run,
    );
    let (disarm, issue) = match ended.and_then(|end| end.try_complete(&mut core.lifecycle)) {
        Ok(disarm) => (disarm, None),
        Err(failure) => (None, Some(failure)),
    };
    let end = match (end, issue) {
        (End::Ready { output, .. }, Some(_)) => End::Forced {
            output,
            cause: drive::Error::Retired,
        },
        (end, _) => end,
    };
    let done = Completed::<_, Infallible, _, _, _, Infallible> {
        state: State::Installed { end, disarm },
        source: marker::PhantomData,
    };
    (done.finish(PROPAGATE).map_err(Error::from), issue)
}

pub use sealed::mode::Mode;
pub(crate) use sealed::mode::Stopped;

pub const PROPAGATE: Mode<false> = Mode;
pub const OBSERVE: Mode<true> = Mode;

type Retirement<C, R, T, X> = (End<C, R, T, X>, Result<Ended, life::Failure>);

enum End<C, R, T, X> {
    Ready { cursor: C, output: R, source: T },
    Forced { output: R, cause: drive::Error },
    Refused(InstallError<X>),
}

enum State<P, E, B, R, T, X> {
    Rejected(E),
    Clock(B),
    Installed {
        end: End<P, R, T, X>,
        disarm: Option<Errno>,
    },
}

#[must_use]
#[repr(transparent)]
pub struct Completed<'i, P, E, R, T = clock::Wall, X = Infallible, B = drive::Error> {
    state: State<P, E, B, R, T, X>,
    source: marker::PhantomData<*mut &'i ()>,
}

type Retired<'i, 'd, H, E, R, C, Q, B = drive::Error> =
    Completed<'i, <H as lending::Head<'d>>::Cursor, E, R, C, <Q as executor::Startup>::Error, B>;
type Finished<'i, 'd, H, E, R, S, Q, B = drive::Error> =
    Retired<'i, 'd, H, E, R, <H as lending::Head<'d>>::Time<<S as clock::Origin<'d>>::Time>, Q, B>;
type Driven<T, Q> = Result<ControlFlow<T, executor::Requested<Q>>, drive::Error>;
type Outcome<R, X, M> = Result<<M as Returned>::Value<R>, Error<<M as Returned>::Retained<R>, X>>;
type LoanResult<E, R, X, M> =
    Result<<M as Returned>::Value<R>, lending::Error<E, <M as Returned>::Retained<R>, X>>;

impl<E, R, T, X, B: Into<drive::Error>> Completed<'_, (), E, R, T, X, B> {
    pub fn finish<M: Returned>(self, _mode: M) -> LoanResult<E, R, X, M> {
        match self.state {
            State::Rejected(error) => Err(lending::Error::Build(error)),
            State::Clock(error) => Err(lending::Error::Run(Error::Drive(error.into()))),
            State::Installed {
                end: End::Ready { output, .. },
                disarm,
            } => M::closed(output, Shutdown::after(None, disarm)).map_err(lending::Error::Run),
            State::Installed {
                end: End::Forced { output, cause },
                disarm,
            } => {
                M::closed(output, Shutdown::after(Some(cause), disarm)).map_err(lending::Error::Run)
            }
            State::Installed {
                end: End::Refused(cause),
                disarm,
            } => Err(lending::Error::Run(Error::Install { cause, disarm })),
        }
    }
}

impl<'i, P, E, R, T, X> Completed<'i, P, E, R, T, X> {
    pub fn reject<'env: 'd, 'd: 'i, Q, Report, Tail>(
        _core: &'i mut life::Core<'env, 'd, Q, Report>,
        _head: Tail,
        error: E,
    ) -> Self
    where
        Tail: lending::Head<'d, Cursor = P>,
        Q: executor::Startup<Error = X>,
    {
        Self {
            state: State::Rejected(error),
            source: marker::PhantomData,
        }
    }
}
