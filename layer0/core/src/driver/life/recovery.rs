use dope_sys::{
    Errno,
    engine::{self, life},
    kernel,
    probe::Stopped,
};
use life::Close as _;

use crate::{
    Backend,
    driver::{
        life::{Final, Lifecycle, native::resolver::Resolver},
        result::{poll, poll::fault::Fault},
    },
    io,
};

/// Exact failure retained beside the attempt which still owns native retirement.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause {
    Completion(Fault),
    Reactor {
        cause: poll::Cause,
        completion: Option<Fault>,
    },
    File(poll::Cause),
    Tuning,
    TimerRefresh(Errno),
}

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Quiesce,
    Finish,
}

pub(in crate::driver) fn terminate(cause: Cause) -> ! {
    kernel::Fatal::Retirement(&cause).terminate()
}

pub(super) fn rearm(resolver: Resolver<'_, '_, impl io::Report, Final>) {
    // SAFETY: the same generation source retains the descriptor through retirement.
    let done = match unsafe { <Backend as engine::raw::Resume<'_, _>>::try_resume(resolver) } {
        Ok(done) => done,
        Err(failure) => stopped(failure),
    };
    done.lifecycle.resuming = false;
}

/// Performs one native transition. Every failed attempt retains its owner.
pub(super) fn retire<'a, 'd, Report: io::Report>(
    lifecycle: &'a mut Lifecycle<'d, Report>,
    phase: Phase,
) -> Resolver<'a, 'd, Report, Final> {
    let result = match phase {
        Phase::Quiesce => <Backend as life::Quiesce<'_, _>>::try_quiesce(Resolver::new(lifecycle)),
        Phase::Finish => {
            <Backend as life::Finish<'_, _>>::try_finish(Resolver::new(lifecycle).into_closing())
        }
    };
    match result {
        Ok(done) => done.into(),
        Err(failure) => stopped(failure),
    }
}

fn stopped<'a, 'd, State, E, Report: io::Report>(
    failure: Stopped<Resolver<'a, 'd, Report, State>, life::Error<E, Fault>>,
) -> !
where
    poll::Cause: From<E>,
{
    let Stopped {
        state: _state,
        cause,
    } = failure;
    let cause: Cause = match cause {
        life::Error::Completion(fault) => Cause::Completion(fault),
        life::Error::Reactor {
            cause,
            completion: done,
        } => Cause::Reactor {
            cause: poll::Cause::from(cause),
            completion: done,
        },
        life::Error::File(cause) => Cause::File(poll::Cause::from(cause)),
        life::Error::Tuning => Cause::Tuning,
    };
    terminate(cause)
}
