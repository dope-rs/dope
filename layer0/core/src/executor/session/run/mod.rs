use std::pin::{self, Pin};

use crate::{Errno, driver::schedule::clock::Sample};
use drive::{clock, turn};
use turn::scope;

use crate::{
    executor::{self, drive, session},
    topology::lending,
};

mod quiesce;

pub(crate) type Outcome<R, C, X> =
    Result<(R, C, Result<(), drive::Error>), executor::InstallError<X>>;

pub(crate) struct Run<'app, 'life: 'app, 'd: 'life, D, Q, Report>
where
    D: executor::raw::Layout<'d>,
{
    pub(super) core: &'app mut session::Core<'life, 'd, Q, Report>,
    pub(super) owner: executor::raw::Owner<'app, 'd, D, executor::raw::Live>,
}

impl<'app, 'life: 'app, 'd: 'life, D, Q, Report: crate::io::Report>
    Run<'app, 'life, 'd, D, Q, Report>
where
    D: executor::raw::App<'d>,
    Q: executor::Startup,
{
    pub(super) fn install(
        core: &'app mut session::Core<'life, 'd, Q, Report>,
        start: Sample,
        backing: Pin<&'app executor::raw::Backing<'d, D>>,
    ) -> Self {
        let (token, driver, mut turn) = core.scope.split();
        turn.sample(start);
        let owner = executor::raw::Owner::install(backing.pin(), token, driver.driver_ref());
        Self { core, owner }
    }

    pub(crate) fn app(&mut self) -> session::App<'_, 'life, 'd, D, Report, Q> {
        session::App {
            access: session::Access::new(self.core, self.owner.view()),
        }
    }

    pub(super) fn admit(&mut self) -> Result<(), executor::InstallError<Q::Error>>
    where
        Q: executor::Startup,
    {
        self.owner
            .admit(self.core.scope.token())
            .and_then(|()| {
                Q::installed(self.core.lifecycle).map_err(executor::InstallError::Startup)
            })
            .inspect_err(|_| Q::failed(self.core.lifecycle))
    }

    fn shutdown<C>(
        self,
        source: C,
    ) -> (
        &'app mut session::Core<'life, 'd, Q, Report>,
        executor::raw::Owner<'app, 'd, D, executor::raw::Draining>,
    )
    where
        C: clock::Time,
    {
        let Self { core, owner } = self;
        let tick = source.start();
        let owner = {
            let (token, driver, mut schedule) = core.scope.split();
            let turn = schedule.begin_at(tick);
            owner.shutdown(token, turn.turn(), &mut *driver)
        };
        (core, owner)
    }

    fn finish_owner(
        core: &mut session::Core<'life, 'd, Q, Report>,
        owner: executor::raw::Owner<'app, 'd, D, executor::raw::Draining>,
        forced: bool,
    ) -> Option<Errno> {
        core.pending = None;
        let ((), disarm) = core.scope.finish::<(), D>(forced, owner);
        disarm
    }

    fn resolve<'report, R>(
        core: &mut session::Core<'life, 'd, Q, Report>,
        owner: executor::raw::Owner<'app, 'd, D, executor::raw::Draining>,
        output: R,
        result: Result<(), drive::Error>,
        disarm: Option<Errno>,
        report: &'report mut session::Completion,
    ) -> session::Result<'report, R, Q::Error> {
        let cleanup = Self::finish_owner(core, owner, result.is_err());
        reported(output, result, disarm.or(cleanup), report)
    }

    fn quiesce<C>(
        core: &mut session::Core<'life, 'd, Q, Report>,
        owner: &executor::raw::Owner<'app, 'd, D, executor::raw::Draining>,
        source: C,
    ) -> Result<(), drive::Error>
    where
        C: clock::Time,
    {
        let state = scope::Scope::new(&mut core.scope, owner.view(), &mut core.pending);
        quiesce::run(state, source, core.lifecycle)
    }

    pub(super) fn finish_child<H, T, C>(
        self,
        source: C,
    ) -> (H::Retired, Result<(), drive::Error>, Option<Errno>)
    where
        H: lending::raw::Head<'d, Joined<T> = D>,
        T: executor::raw::App<'d>,
        C: clock::Time,
    {
        let (core, owner) = self.shutdown(source);
        let result = Self::quiesce(core, &owner, source);
        core.pending = None;
        let (head, disarm) = core.scope.finish::<H, T>(result.is_err(), owner);
        (head, result, disarm)
    }

    pub(super) fn cancel_child<H, T>(self) -> (H::Retired, Option<Errno>)
    where
        H: lending::raw::Head<'d, Joined<T> = D>,
        T: executor::raw::App<'d>,
    {
        let now = self.core.scope.driver_ref().clock().now().into();
        let (core, owner) = self.shutdown(clock::at(now));
        core.pending = None;
        core.scope.finish::<H, T>(true, owner)
    }
}

pub(super) fn complete<'report, R, C, X>(
    outcome: Outcome<R, C, X>,
    disarm: Option<Errno>,
    report: &'report mut session::Completion,
) -> session::Result<'report, R, X> {
    match outcome {
        Ok((output, _, result)) => reported(output, result, disarm, report),
        Err(cause) => Err(session::Error::Install { cause, disarm }),
    }
}

pub(crate) fn reported<'report, R, X>(
    output: R,
    result: Result<(), drive::Error>,
    disarm: Option<Errno>,
    report: &'report mut session::Completion,
) -> session::Result<'report, R, X> {
    let (drive, disarm) = match (result, disarm) {
        (Ok(()), None) => return Ok(output),
        (Ok(()), Some(cause)) => (drive::Error::TimerDisarm(cause), None),
        (Err(drive), disarm) => (drive, disarm),
    };
    Err(report.failed(output, drive, disarm))
}

pub(crate) fn finish_parent<
    'report,
    'parent,
    'life,
    'd: 'life + 'parent,
    H,
    Q,
    R,
    C,
    Report: crate::io::Report,
>(
    core: &mut session::Core<'life, 'd, Q, Report>,
    (app, park): (lending::raw::Borrowed<'parent, H>, H::ParkPlan),
    report: &'report mut session::Completion,
    outcome: Outcome<R, C, Q::Error>,
    disarm: Option<Errno>,
) -> session::Result<'report, R, Q::Error>
where
    H: lending::raw::Resume<'d>,
    C: clock::Time,
    Q: executor::Startup,
{
    let backing = pin::pin!(executor::raw::Backing::prepared(
        core.scope.token(),
        app,
        park
    ));
    let driver = core.scope.driver_ref();
    // SAFETY: child native retirement transferred this exact stopped head and plan.
    let owner =
        unsafe { executor::raw::Owner::resume(backing.as_ref().pin(), core.scope.token(), driver) };
    match outcome {
        Ok((output, source, result)) => {
            let result = result.and_then(|()| Run::quiesce(core, &owner, source));
            Run::resolve(core, owner, output, result, disarm, report)
        }
        Err(cause) => {
            let cleanup = Run::finish_owner(core, owner, true);
            Err(session::Error::Install {
                cause,
                disarm: disarm.or(cleanup),
            })
        }
    }
}
