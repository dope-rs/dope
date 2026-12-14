pub struct Mode<const OBSERVE: bool>;

use std::{convert::Infallible, pin};

use dope_sys::io::reactor::event;

use crate::{
    driver::life::{self, domain::sealed::retire},
    executor::{
        self,
        drive::{self, clock},
        session::{
            App, Completed, End, Error, Install, LoanResult, Outcome, Returned, Shutdown, State,
        },
    },
    topology::lending,
};

type Cursor<'loan, O, P> = (P, crate::LocalMarker<(&'loan (), O)>);

pub(crate) struct Stopped<'a, C, T>(&'a mut C, pin::Pin<&'a T>);

impl<'a, C, T> Stopped<'a, C, T> {
    pub(crate) fn into_parts(self) -> (&'a mut C, pin::Pin<&'a T>) {
        (self.0, self.1)
    }
}

impl<const OBSERVE: bool> Mode<OBSERVE>
where
    Self: Returned,
{
    pub fn run<'env: 'd, 'd, Q, Report, D, S, R>(
        self,
        core: &mut life::Core<'env, 'd, Q, Report>,
        app: D,
        source: S,
        run: impl for<'app> FnOnce(&mut App<'app, 'env, 'd, D, Report, Q>) -> R,
    ) -> Outcome<R, Q::Error, Self>
    where
        D: executor::raw::App<'d>,
        S: clock::Origin<'d>,
        Q: executor::Startup,
        Report: event::Report<Event = crate::Reported>,
    {
        Install::start(core, (), source)?
            .with_app::<_, Infallible, _, Infallible>(app, run)
            .finish(self)
            .map_err(Error::from)
    }

    pub fn lend<'env: 'd, 'd, Q, Report, O, E, R, D, C>(
        self,
        core: &mut life::Core<'env, 'd, Q, Report>,
        owner: O,
        body: impl for<'loan> FnOnce(
            &'loan mut life::Core<'env, 'd, Q, Report>,
            lending::Borrowed<'loan, O>,
        ) -> (
            Completed<
                'loan,
                Cursor<'loan, O, <O::ParkPlan as executor::raw::Plan>::Cursor>,
                E,
                R,
                C,
                Q::Error,
            >,
            D,
        ),
    ) -> (LoanResult<E, R, Q::Error, Self>, D)
    where
        O: lending::Root<'d> + lending::Resume<'d>,
        C: clock::Time,
        Q: executor::Startup,
        Report: event::Report<Event = crate::Reported>,
    {
        let (outcome, disarm, ended, data) = {
            let mut owner = pin::pin!(owner);
            let head = lending::Borrowed::new(owner.as_mut());
            let (Completed { state, .. }, data) = body(core, head);
            let (end, disarm) = match state {
                State::Rejected(error) => return (Err(lending::Error::Build(error)), data),
                State::Clock(error) => {
                    return (Err(lending::Error::Run(Error::Drive(error))), data);
                }
                State::Installed { end, disarm } => (end, disarm),
            };
            let (park, parent) = match end {
                End::Ready {
                    cursor: (cursor, _),
                    output,
                    source,
                } => match <O::ParkPlan as executor::raw::Plan>::restore(cursor, owner.as_ref()) {
                    Ok(park) => (
                        park,
                        End::Ready {
                            cursor: (),
                            output,
                            source,
                        },
                    ),
                    Err(error) => (
                        O::ParkPlan::default(),
                        End::Forced {
                            output,
                            cause: drive::Error::ResumePlan(error),
                        },
                    ),
                },
                End::Forced { output, cause } => {
                    (O::ParkPlan::default(), End::Forced { output, cause })
                }
                End::Refused(cause) => (O::ParkPlan::default(), End::Refused(cause)),
            };
            let backing = pin::pin!(core.token.bind(executor::raw::Stored {
                app: owner.as_mut(),
                park,
            }));
            let mut app = retire::resume(Stopped(core, backing.as_ref()));
            let (outcome, ended) = match parent {
                End::Ready { output, source, .. } => {
                    let failure = app.quiesce(source).err();
                    let ended = retire::finish(app, failure.is_some());
                    (Ok((output, failure)), ended)
                }
                End::Forced { output, cause } => {
                    (Ok((output, Some(cause))), retire::finish(app, true))
                }
                End::Refused(cause) => (Err(cause), retire::finish(app, true)),
            };
            (outcome, disarm, ended, data)
        };
        let disarm = disarm.or(ended.complete(&mut core.lifecycle));
        let result = match outcome {
            Ok((output, failure)) => Self::closed(
                output,
                Shutdown::after(failure.or_else(|| core.active().err()), disarm),
            ),
            Err(cause) => Err(Error::Install { cause, disarm }),
        }
        .map_err(lending::Error::Run);
        (result, data)
    }
}
