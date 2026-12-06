pub trait Sealed {}

impl<const OBSERVE: bool> Sealed for super::Mode<OBSERVE> {}

use std::{mem, pin};

use dope_sys::io::reactor::event;

use crate::{
    driver::life::{self, domain},
    executor::{
        self,
        drive::{self, clock},
        session::{Error, LoanResult, Returned, Shutdown, State, run},
    },
    topology::lending,
};

pub(super) fn finish<'i, 'env: 'd, 'd: 'i, M, O, E, R, C, Q, Report, X>(
    core: &'i mut life::Core<'env, 'd, Q, Report>,
    mut owner: pin::Pin<&mut mem::ManuallyDrop<O>>,
    state: State<O::ParkPlan, E, drive::Error, R, C, X>,
) -> LoanResult<E, R, X, M>
where
    M: Returned,
    O: lending::Root<'d> + lending::raw::Resume<'d>,
    C: clock::Time,
    Q: executor::Startup,
    Report: event::Report<Event = crate::Reported>,
{
    let ready = match state {
        State::Installed {
            head,
            result,
            disarm,
        } => Ok((head, result, disarm)),
        State::Rejected(error) => Err(lending::Error::Build(error)),
        State::Clock(error) => Err(lending::Error::Run(Error::Drive(error))),
    };
    let (park, result, disarm) = match ready {
        Ok(ready) => ready,
        Err(error) => {
            // SAFETY: the body returned without installing this pinned owner.
            unsafe { lending::raw::Project::release(owner.as_mut()) };
            return Err(error);
        }
    };
    let backing = pin::pin!(executor::raw::Backing::prepared(
        &core.token,
        lending::raw::Project::exclusive(owner.as_mut()),
        park,
    ));
    // SAFETY: the child finished before returning its parent's exact park plan.
    let mut app = unsafe { domain::raw::resume(core, backing.as_ref()) };
    match result {
        Ok((output, quiesce)) => {
            let failure = match quiesce {
                Ok(source) => run::quiesce(&mut app, source).err(),
                Err(cause) => Some(cause),
            };
            let ((), (), cleanup) = domain::raw::finish::<(), _, _>(app, failure.is_some(), ());
            M::closed(output, Shutdown::after(failure, disarm.or(cleanup)))
                .map_err(lending::Error::Run)
        }
        Err(cause) => {
            let ((), (), cleanup) = domain::raw::finish::<(), _, _>(app, true, ());
            Err(lending::Error::Run(Error::Install {
                cause,
                disarm: disarm.or(cleanup),
            }))
        }
    }
}
