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
        self.core.execute::<drive::clock::Wall, _, _, _, _, _>(
            self.head,
            app,
            self.start,
            drive::clock::wall(),
            run,
        )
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
        self.core.execute::<drive::clock::Wall, _, _, _, _, _>(
            self.head,
            app,
            self.start,
            drive::clock::wall(),
            |app| app.drive_until(wait).map(|exit| exit.map_break(Into::into)),
        )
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
        self.core
            .execute::<drive::clock::Bound<drive::clock::Span>, _, _, _, _, _>(
                self.head, app, self.start, timeout, run,
            )
    }
}

impl<'env: 'd, 'd, Q: executor::Startup, Report: crate::io::Report>
    life::Core<'env, 'd, Q, Report>
{
    pub fn with_app<D, R>(
        &mut self,
        app: D,
        run: impl for<'app> FnOnce(&mut App<'app, 'env, 'd, D, Report, Q>) -> R,
    ) -> Result<R, Q::Error>
    where
        D: executor::raw::App<'d>,
    {
        let sample = self.sample(None).map_err(Error::Drive)?;
        self.execute::<drive::clock::Wall, _, _, _, _, _>(
            (),
            app,
            sample,
            drive::clock::wall(),
            run,
        )
        .finish_root()
    }

    pub fn with_quiesce<D, R>(
        &mut self,
        app: D,
        timeout: time::Duration,
        run: impl for<'app> FnOnce(&mut App<'app, 'env, 'd, D, Report, Q>) -> R,
    ) -> Result<R, Q::Error>
    where
        D: executor::raw::App<'d>,
    {
        let sample = self.sample(None).map_err(Error::Drive)?;
        self.execute::<drive::clock::Bound<drive::clock::Span>, _, _, _, _, _>(
            (),
            app,
            sample,
            timeout,
            run,
        )
        .finish_root()
    }

    pub fn with_at_for<D, R>(
        &mut self,
        app: D,
        start: clock::Deadline<'d>,
        timeout: time::Duration,
        run: impl for<'app> FnOnce(&mut App<'app, 'env, 'd, D, Report, Q>) -> R,
    ) -> Result<R, Q::Error>
    where
        D: executor::raw::App<'d>,
    {
        let sample = self.sample(Some(start)).map_err(Error::Drive)?;
        let clock = self.driver_ref().clock();
        self.execute::<drive::clock::Bound<drive::clock::Span, clock::Deadline<'d>>, _, _, _, _, _>(
            (),
            app,
            sample,
            (clock, timeout),
            run,
        )
        .finish_root()
    }

    pub fn drive<R>(&mut self, root: R) -> StdResult<R::Output, drive::Error>
    where
        R: executor::boot::Root<'d>,
    {
        let observer = self.source;
        let state = drive::turn::scope::Boot::try_new(self).map_err(drive::Error::from);
        drive::block::run_boot(state, root, observer)
    }

    pub fn admit<'i, H, E, R, C>(
        &'i mut self,
        head: H,
        start: Option<clock::Deadline<'d>>,
    ) -> StdResult<Session<'i, 'env, 'd, Q, Report, H>, Completed<'i, H::Retired, E, R, C, Q::Error>>
    where
        H: lending::raw::Head<'d>,
    {
        match self.sample(start) {
            Ok(start) => Ok(Session {
                core: self,
                head,
                start,
            }),
            Err(error) => Err(Completed {
                state: State::Clock(error),
                source: marker::PhantomData,
            }),
        }
    }

    pub fn reject<'i, H, E, R, C>(
        &'i mut self,
        _head: H,
        error: E,
    ) -> Completed<'i, H::Retired, E, R, C, Q::Error>
    where
        H: lending::raw::Head<'d>,
    {
        Completed {
            state: State::Rejected(error),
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

impl<'env: 'd, 'd, Q, Report: crate::io::Report> life::Core<'env, 'd, Q, Report> {
    fn sample(&self, start: Option<clock::Deadline<'d>>) -> StdResult<clock::Sample, drive::Error> {
        let now = start.map_or_else(time::Instant::now, clock::Deadline::into_raw);
        self.check_time(now)?;
        Ok(clock::Sample::new(now))
    }

    fn check_time(&self, now: time::Instant) -> StdResult<(), drive::Error> {
        let current = self.driver_ref().clock().now().into_raw();
        if now < current {
            return Err(drive::Error::regression(now, current));
        }
        Ok(())
    }
}
