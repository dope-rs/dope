use dope_sys::{
    Errno,
    engine::{self, life},
    kernel,
    probe::Stopped,
};
use life::Close as _;

use crate::{
    Backend, driver,
    driver::{
        life::{Final, native::resolver::Resolver},
        result::{poll, poll::fault::Fault},
    },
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

/// Successful native retirement retaining its exact driver borrow.
///
/// An unsuccessful attempt cannot supply retirement authority.
///
#[must_use]
pub(super) struct Recovered<'a, 'd> {
    context: driver::Context<'a, 'd>,
}

pub(in crate::driver) fn terminate(_context: driver::Context<'_, '_>, cause: Cause) -> ! {
    kernel::Fatal::Retirement(&cause).terminate()
}

pub(super) fn rearm(last: Final<'_, '_>) {
    let resolver = Resolver::from(last);
    // SAFETY: the same generation source retains the descriptor through retirement.
    let done = match unsafe { <Backend as engine::raw::Resume<'_, _>>::try_resume(resolver) } {
        Ok(done) => done,
        Err(failure) => stopped(failure),
    };
    done.local.lifecycle.resuming = false;
}

/// Performs one native transition. Every failed attempt retains its owner.
pub(super) fn retire<'a, 'd>(context: driver::Context<'a, 'd>, phase: Phase) -> Recovered<'a, 'd> {
    let result = match phase {
        Phase::Quiesce => <Backend as life::Quiesce<'_, _>>::try_quiesce(Resolver::from(context))
            .map(life::Quiesced::into_inner),
        Phase::Finish => {
            <Backend as life::Finish<'_, _>>::try_finish(Resolver::from(context).into_closing())
                .map(life::Quiesced::into_inner)
        }
    };
    match result {
        Ok(resolver) => Recovered {
            context: resolver.into_context(),
        },
        Err(failure) => stopped(failure),
    }
}

fn stopped<'a, 'd, State, E>(
    failure: Stopped<Resolver<'a, 'd, State>, life::Error<E, Fault>>,
) -> !
where
    poll::Cause: From<E>,
{
    let Stopped { state, cause } = failure;
    let context = state.into_context();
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
    terminate(context, cause)
}

impl<'a, 'd> Recovered<'a, 'd> {
    pub(super) fn into_context(self) -> driver::Context<'a, 'd> {
        // Successful native quiescence drained completions and ended every
        // request borrow in this exact context; settle its remaining flights.
        self.context.storage.0.flights.finish();
        self.context
    }
}
