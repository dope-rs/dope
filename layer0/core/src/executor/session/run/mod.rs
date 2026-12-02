use std::{marker, pin};

use crate::{
    Errno,
    driver::life,
    executor::{self, drive, session},
    topology::lending,
};
use drive::clock;

mod quiesce;

impl<'app, 'env: 'd, 'd: 'app, D, Q, Report: crate::io::Report>
    session::App<'app, 'env, 'd, D, Report, Q>
where
    D: executor::raw::App<'d>,
    Q: executor::Startup,
{
    fn retire<H, T>(self, forced: bool) -> (H::Retired, Option<Errno>)
    where
        H: lending::raw::Head<'d, Joined<T> = D>,
        T: executor::raw::App<'d>,
    {
        let Self {
            core,
            stored,
            install,
        } = self;
        core.finish::<H, T>(forced, stored, install)
    }
}

impl<'env: 'd, 'd, Q, Report: crate::io::Report> life::Core<'env, 'd, Q, Report> {
    pub(super) fn execute<'i, C, H, T, E, R, B>(
        &'i mut self,
        head: H,
        app: T,
        start: crate::driver::schedule::clock::Sample,
        timeout: impl Into<C>,
        run: impl for<'app> FnOnce(&mut session::App<'app, 'env, 'd, H::Joined<T>, Report, Q>) -> R,
    ) -> session::Completed<'i, H::Retired, E, R, H::Time<C>, Q::Error, B>
    where
        H: lending::raw::Head<'d>,
        T: executor::raw::App<'d>,
        C: clock::Time,
        Q: executor::Startup,
    {
        let backing = pin::pin!(executor::raw::Backing::new(&self.token, head.join(app),));
        let mut app = session::App::install(self, start, backing.as_ref());
        let state = match app.admit() {
            Err(cause) => {
                let now = app.core.driver_ref().clock().now().into_raw();
                app.shutdown(crate::driver::schedule::clock::Sample::new(now));
                let (head, disarm) = app.retire::<H, T>(true);
                session::State::Install {
                    head,
                    cause,
                    disarm,
                }
            }
            Ok(()) => {
                let output = run(&mut app);
                let source = timeout.into();
                app.shutdown(source.start());
                match quiesce::run(&mut app, source) {
                    Ok(()) => {
                        let (head, disarm) = app.retire::<H, T>(false);
                        session::State::Ran {
                            head,
                            output,
                            source: H::retain(source),
                            disarm,
                        }
                    }
                    Err(cause) => {
                        let (head, disarm) = app.retire::<H, T>(true);
                        session::State::Failed {
                            head,
                            output,
                            cause,
                            disarm,
                        }
                    }
                }
            }
        };
        session::Completed {
            state,
            source: marker::PhantomData,
        }
    }

    pub fn with_provider<O, E, R, D, C>(
        &mut self,
        owner: O,
        body: impl for<'loan> FnOnce(
            &'loan mut Self,
            lending::raw::Borrowed<'loan, O>,
        )
            -> (session::Completed<'loan, O::ParkPlan, E, R, C, Q::Error>, D),
    ) -> (lending::Result<E, R, Q::Error>, D)
    where
        O: lending::Root<'d> + lending::raw::Resume<'d>,
        C: drive::clock::Time,
        Q: executor::Startup,
    {
        let mut owner = pin::pin!(owner);
        let head = lending::raw::Owner::new(owner.as_mut());
        let (session::Completed { state, .. }, data) = body(self, head);
        let result = match state {
            session::State::Rejected(error) => Err(lending::Error::Build(error)),
            session::State::Clock(error) => Err(lending::Error::Run(session::Error::Drive(error))),
            session::State::Ran {
                head: park,
                output,
                source,
                disarm,
            } => {
                let head = lending::raw::Owner::new(owner.as_mut());
                let backing = pin::pin!(executor::raw::Backing::prepared(&self.token, head, park));
                // SAFETY: child retirement left this exact head stopped; the body loan has ended.
                let mut app = unsafe { session::App::resume(self, backing.as_ref()) };
                match quiesce::run(&mut app, source) {
                    Ok(()) => {
                        let ((), cleanup) = app.retire::<(), _>(false);
                        reported(output, disarm.or(cleanup)).map_err(lending::Error::Run)
                    }
                    Err(cause) => {
                        let ((), cleanup) = app.retire::<(), _>(true);
                        Err(lending::Error::Run(session::Error::Quiesce {
                            output,
                            drive: cause,
                            disarm: disarm.or(cleanup),
                        }))
                    }
                }
            }
            session::State::Failed {
                head: park,
                output,
                cause,
                disarm,
            } => {
                let head = lending::raw::Owner::new(owner.as_mut());
                let backing = pin::pin!(executor::raw::Backing::prepared(&self.token, head, park));
                // SAFETY: child retirement left this exact head stopped; the body loan has ended.
                let app = unsafe { session::App::resume(self, backing.as_ref()) };
                let ((), cleanup) = app.retire::<(), _>(true);
                Err(lending::Error::Run(session::Error::Quiesce {
                    output,
                    drive: cause,
                    disarm: disarm.or(cleanup),
                }))
            }
            session::State::Install {
                head: park,
                cause,
                disarm,
            } => {
                let head = lending::raw::Owner::new(owner.as_mut());
                let backing = pin::pin!(executor::raw::Backing::prepared(&self.token, head, park));
                // SAFETY: failed child admission retired native work before the body loan ended.
                let app = unsafe { session::App::resume(self, backing.as_ref()) };
                let ((), cleanup) = app.retire::<(), _>(true);
                Err(lending::Error::Run(session::Error::Install {
                    cause,
                    disarm: disarm.or(cleanup),
                }))
            }
        };
        (result, data)
    }
}

pub(crate) fn reported<R, X>(output: R, disarm: Option<Errno>) -> session::Result<R, X> {
    match disarm {
        None => Ok(output),
        Some(cause) => Err(session::Error::Quiesce {
            output,
            drive: drive::Error::TimerDisarm(cause),
            disarm: None,
        }),
    }
}
