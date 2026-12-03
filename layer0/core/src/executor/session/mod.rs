use std::{marker, ops::ControlFlow, result::Result as StdResult, time};

use crate::{
    Errno,
    driver::{self, life, schedule::clock},
};

use crate::{
    executor::{self, InstallError, drive},
    topology::lending,
};

mod app;
mod error;
pub(crate) mod run;

pub use app::App;
pub use error::Error;
/// Session completion preserving output when quiescence fails.
pub type Result<T, X = std::convert::Infallible> = std::result::Result<T, Error<T, X>>;

/// Exact runtime failures borrowed independently of retained application output.
#[derive(Debug)]
pub enum Cause<'a, X = std::convert::Infallible> {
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

pub struct Session<'i, 'env: 'd, 'd: 'i, Q: 'd, Report, H = ()> {
    core: &'i mut life::Core<'env, 'd, Q, Report>,
    head: H,
    start: clock::Sample,
}

enum State<H, E, B, R, C, X> {
    Rejected(E),
    Clock(B),
    Ran {
        head: H,
        output: R,
        source: C,
        disarm: Option<Errno>,
    },
    Failed {
        head: H,
        output: R,
        cause: drive::Error,
        disarm: Option<Errno>,
    },
    Install {
        head: H,
        cause: InstallError<X>,
        disarm: Option<Errno>,
    },
}

#[must_use]
#[repr(transparent)]
pub struct Completed<
    'i,
    H,
    E,
    R,
    C = drive::clock::Wall,
    X = std::convert::Infallible,
    B = drive::Error,
> {
    state: State<H, E, B, R, C, X>,
    source: marker::PhantomData<*mut &'i ()>,
}

impl<'i, 'env: 'd, 'd: 'i, Q: executor::Startup, H, Report: crate::io::Report>
    Session<'i, 'env, 'd, Q, Report, H>
where
    H: lending::raw::Head<'d>,
{
    pub fn admit<E, R, C>(
        core: &'i mut life::Core<'env, 'd, Q, Report>,
        head: H,
        start: Option<clock::Deadline<'d>>,
    ) -> StdResult<Session<'i, 'env, 'd, Q, Report, H>, Completed<'i, H::Retired, E, R, C, Q::Error>>
    {
        match drive::clock::sample(core.driver_ref().clock(), start) {
            Ok(start) => Ok(Session { core, head, start }),
            Err(error) => Err(Completed {
                state: State::Clock(error),
                source: marker::PhantomData,
            }),
        }
    }

    pub fn driver(&mut self) -> &mut driver::Local<'d> {
        self.core.driver()
    }

    pub fn reject<E, R, C>(self, error: E) -> Completed<'i, H::Retired, E, R, C, Q::Error> {
        Completed {
            state: State::Rejected(error),
            source: marker::PhantomData,
        }
    }

    pub fn with_app<A, E, R>(
        self,
        app: A,
        run: impl for<'run> FnOnce(&mut App<'run, 'env, 'd, H::Joined<A>, Report, Q>) -> R,
    ) -> Completed<'i, H::Retired, E, R, H::Time<drive::clock::Wall>, Q::Error>
    where
        A: executor::raw::App<'d>,
    {
        self.execute::<drive::clock::Wall, _, _, _, _>(app, drive::clock::wall(), run)
    }

    pub fn drive_until<A, W, E, T>(
        self,
        app: A,
        wait: W,
    ) -> Completed<
        'i,
        H::Retired,
        E,
        StdResult<ControlFlow<T, executor::Requested<Q>>, drive::Error>,
        H::Time<drive::clock::Wall>,
        Q::Error,
    >
    where
        A: executor::raw::App<'d>,
        W: executor::root::Root<'d>,
        W::Output: Into<T>,
    {
        self.execute::<drive::clock::Wall, _, _, _, _>(app, drive::clock::wall(), |app| {
            app.drive_until(wait).map(|exit| exit.map_break(Into::into))
        })
    }

    pub fn with_quiesce<A, E, R>(
        self,
        app: A,
        timeout: time::Duration,
        run: impl for<'run> FnOnce(&mut App<'run, 'env, 'd, H::Joined<A>, Report, Q>) -> R,
    ) -> Completed<'i, H::Retired, E, R, H::Time<drive::clock::Bound<drive::clock::Span>>, Q::Error>
    where
        A: executor::raw::App<'d>,
    {
        self.execute::<drive::clock::Bound<drive::clock::Span>, _, _, _, _>(app, timeout, run)
    }

    pub fn with_at_for<A, E, R>(
        self,
        app: A,
        timeout: time::Duration,
        run: impl for<'run> FnOnce(&mut App<'run, 'env, 'd, H::Joined<A>, Report, Q>) -> R,
    ) -> Completed<
        'i,
        H::Retired,
        E,
        R,
        H::Time<drive::clock::Bound<drive::clock::Span, clock::Deadline<'d>>>,
        Q::Error,
    >
    where
        A: executor::raw::App<'d>,
    {
        let clock = self.core.driver_ref().clock();
        self.execute::<drive::clock::Bound<drive::clock::Span, clock::Deadline<'d>>, _, _, _, _>(
            app,
            (clock, timeout),
            run,
        )
    }

    fn execute<C, T, E, R, B>(
        self,
        app: T,
        timeout: impl Into<C>,
        run: impl for<'app> FnOnce(&mut App<'app, 'env, 'd, H::Joined<T>, Report, Q>) -> R,
    ) -> Completed<'i, H::Retired, E, R, H::Time<C>, Q::Error, B>
    where
        T: executor::raw::App<'d>,
        C: drive::clock::Time,
        Q: executor::Startup,
    {
        let Self { core, head, start } = self;
        let backing = std::pin::pin!(executor::raw::Backing::new(&core.token, head.join(app),));
        let mut app = core.install(start, backing.as_ref());
        let admission = {
            let result = 'admit: {
                let stored = app.core.token.pin_mut(app.stored).project();
                if let Err(error) = executor::raw::App::admit(
                    stored.app.as_ref(),
                    &mut driver::settings::claim::Needs::new(),
                ) {
                    break 'admit Err(error.into());
                }
                if <H::Joined<T> as executor::raw::App<'d>>::PARK {
                    let Some(count) = executor::raw::Plan::prepare::<H::Joined<T>>(
                        stored.park,
                        stored.app.as_ref(),
                    ) else {
                        break 'admit Err(executor::InstallError::CoordinatorCountOverflow);
                    };
                    if let Err(error) = count.admit() {
                        break 'admit Err(error);
                    }
                }
                match Q::installed(app.core.source) {
                    Ok(()) => Ok(()),
                    Err(error) => Err(executor::InstallError::Startup(error)),
                }
            };
            if result.is_err() {
                executor::failed(app.core.source);
            }
            result
        };
        let state = match admission {
            Err(cause) => {
                let now = app.core.driver_ref().clock().now().into_raw();
                life::Core::shutdown(&mut app, clock::Sample::new(now));
                let (head, disarm) = life::Core::finish::<H, T>(app, true);
                State::Install {
                    head,
                    cause,
                    disarm,
                }
            }
            Ok(()) => {
                let output = run(&mut app);
                let source = timeout.into();
                life::Core::shutdown(&mut app, source.start());
                match run::quiesce(&mut app, source) {
                    Ok(()) => {
                        let (head, disarm) = life::Core::finish::<H, T>(app, false);
                        State::Ran {
                            head,
                            output,
                            source: H::retain(source),
                            disarm,
                        }
                    }
                    Err(cause) => {
                        let (head, disarm) = life::Core::finish::<H, T>(app, true);
                        State::Failed {
                            head,
                            output,
                            cause,
                            disarm,
                        }
                    }
                }
            }
        };
        Completed {
            state,
            source: marker::PhantomData,
        }
    }
}

impl<'i, E, R, C, X> Completed<'i, (), E, R, C, X> {
    pub fn finish(self) -> lending::Result<E, R, X> {
        match self.state {
            State::Rejected(error) => Err(lending::Error::Build(error)),
            State::Clock(error) => Err(lending::Error::Run(Error::Drive(error))),
            State::Ran {
                head: (),
                output,
                source: _,
                disarm,
            } => run::reported(output, disarm).map_err(lending::Error::Run),
            State::Failed {
                head: (),
                output,
                cause,
                disarm,
            } => Err(lending::Error::Run(Error::Quiesce {
                output,
                drive: cause,
                disarm,
            })),
            State::Install {
                head: (),
                cause,
                disarm,
            } => Err(lending::Error::Run(Error::Install { cause, disarm })),
        }
    }
}

impl<'i, R, X> Completed<'i, (), std::convert::Infallible, R, (), X, std::convert::Infallible> {
    fn finish_root(self) -> Result<R, X> {
        match self.state {
            State::Rejected(never) | State::Clock(never) => match never {},
            State::Ran {
                head: (),
                output,
                source: _,
                disarm,
            } => run::reported(output, disarm),
            State::Failed {
                head: (),
                output,
                cause,
                disarm,
            } => Err(Error::Quiesce {
                output,
                drive: cause,
                disarm,
            }),
            State::Install {
                head: (),
                cause,
                disarm,
            } => Err(Error::Install { cause, disarm }),
        }
    }
}

impl<'i, 'env: 'd, 'd: 'i, Q: executor::Startup, Report: crate::io::Report>
    Session<'i, 'env, 'd, Q, Report>
{
    pub fn run<D, R>(
        core: &'i mut life::Core<'env, 'd, Q, Report>,
        app: D,
        run: impl for<'app> FnOnce(&mut App<'app, 'env, 'd, D, Report, Q>) -> R,
    ) -> Result<R, Q::Error>
    where
        D: executor::raw::App<'d>,
    {
        let sample = drive::clock::sample(core.driver_ref().clock(), None).map_err(Error::Drive)?;
        Self {
            core,
            head: (),
            start: sample,
        }
        .execute::<drive::clock::Wall, _, _, _, _>(app, drive::clock::wall(), run)
        .finish_root()
    }

    pub fn run_for<D, R>(
        core: &'i mut life::Core<'env, 'd, Q, Report>,
        app: D,
        timeout: time::Duration,
        run: impl for<'app> FnOnce(&mut App<'app, 'env, 'd, D, Report, Q>) -> R,
    ) -> Result<R, Q::Error>
    where
        D: executor::raw::App<'d>,
    {
        let sample = drive::clock::sample(core.driver_ref().clock(), None).map_err(Error::Drive)?;
        Self {
            core,
            head: (),
            start: sample,
        }
        .execute::<drive::clock::Bound<drive::clock::Span>, _, _, _, _>(app, timeout, run)
        .finish_root()
    }

    pub fn run_at<D, R>(
        core: &'i mut life::Core<'env, 'd, Q, Report>,
        app: D,
        start: clock::Deadline<'d>,
        timeout: time::Duration,
        run: impl for<'app> FnOnce(&mut App<'app, 'env, 'd, D, Report, Q>) -> R,
    ) -> Result<R, Q::Error>
    where
        D: executor::raw::App<'d>,
    {
        let sample =
            drive::clock::sample(core.driver_ref().clock(), Some(start)).map_err(Error::Drive)?;
        let clock = core.driver_ref().clock();
        Self {
            core,
            head: (),
            start: sample,
        }
        .execute::<drive::clock::Bound<drive::clock::Span, clock::Deadline<'d>>, _, _, _, _>(
            app,
            (clock, timeout),
            run,
        )
        .finish_root()
    }

    pub fn lend<O, E, R, D, C>(
        core: &'i mut life::Core<'env, 'd, Q, Report>,
        owner: O,
        body: impl for<'loan> FnOnce(
            &'loan mut life::Core<'env, 'd, Q, Report>,
            lending::raw::Borrowed<'loan, O>,
        ) -> (Completed<'loan, O::ParkPlan, E, R, C, Q::Error>, D),
    ) -> (lending::Result<E, R, Q::Error>, D)
    where
        O: lending::Root<'d> + lending::raw::Resume<'d>,
        C: drive::clock::Time,
        Q: executor::Startup,
    {
        let mut owner = std::pin::pin!(owner);
        let head = lending::raw::Owner::new(owner.as_mut());
        let (Completed { state, .. }, data) = body(core, head);
        let result = match state {
            State::Rejected(error) => Err(lending::Error::Build(error)),
            State::Clock(error) => Err(lending::Error::Run(Error::Drive(error))),
            State::Ran {
                head: park,
                output,
                source,
                disarm,
            } => {
                let head = lending::raw::Owner::new(owner.as_mut());
                let backing =
                    std::pin::pin!(executor::raw::Backing::prepared(&core.token, head, park));
                // SAFETY: child retirement left this exact head stopped; the body loan has ended.
                let mut app = unsafe { core.resume(backing.as_ref()) };
                match run::quiesce(&mut app, source) {
                    Ok(()) => {
                        let ((), cleanup) = life::Core::finish::<(), _>(app, false);
                        run::reported(output, disarm.or(cleanup)).map_err(lending::Error::Run)
                    }
                    Err(cause) => {
                        let ((), cleanup) = life::Core::finish::<(), _>(app, true);
                        Err(lending::Error::Run(Error::Quiesce {
                            output,
                            drive: cause,
                            disarm: disarm.or(cleanup),
                        }))
                    }
                }
            }
            State::Failed {
                head: park,
                output,
                cause,
                disarm,
            } => {
                let head = lending::raw::Owner::new(owner.as_mut());
                let backing =
                    std::pin::pin!(executor::raw::Backing::prepared(&core.token, head, park));
                // SAFETY: child retirement left this exact head stopped; the body loan has ended.
                let app = unsafe { core.resume(backing.as_ref()) };
                let ((), cleanup) = life::Core::finish::<(), _>(app, true);
                Err(lending::Error::Run(Error::Quiesce {
                    output,
                    drive: cause,
                    disarm: disarm.or(cleanup),
                }))
            }
            State::Install {
                head: park,
                cause,
                disarm,
            } => {
                let head = lending::raw::Owner::new(owner.as_mut());
                let backing =
                    std::pin::pin!(executor::raw::Backing::prepared(&core.token, head, park));
                // SAFETY: failed child admission retired native work before the body loan ended.
                let app = unsafe { core.resume(backing.as_ref()) };
                let ((), cleanup) = life::Core::finish::<(), _>(app, true);
                Err(lending::Error::Run(Error::Install {
                    cause,
                    disarm: disarm.or(cleanup),
                }))
            }
        };
        (result, data)
    }
}

impl<'i, H, E, R, C, X> Completed<'i, H, E, R, C, X> {
    pub fn reject<'env: 'd, 'd: 'i, Q, Report, T>(
        _core: &'i mut life::Core<'env, 'd, Q, Report>,
        _head: T,
        error: E,
    ) -> Self
    where
        T: lending::raw::Head<'d, Retired = H>,
        Q: executor::Startup<Error = X>,
    {
        Self {
            state: State::Rejected(error),
            source: marker::PhantomData,
        }
    }
}
