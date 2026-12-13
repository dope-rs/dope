use std::pin::Pin;

use dope_sys::io::reactor::event;
use o3::base::cell::{brand, region};

use crate::{
    driver::{
        life::{
            self,
            finish::{Ended, Finish},
        },
        schedule::clock::Sample,
    },
    executor::{self, session, session::Permit},
    topology::lending,
};

type Parent<'o, 'd, O> = region::Value<
    brand::Identity<'d>,
    executor::raw::Stored<Pin<&'o mut O>, <O as executor::raw::Layout<'d>>::ParkPlan>,
>;

pub(crate) fn resume<'app, 'env: 'd, 'd: 'app, 'o: 'app, O, Q, Report>(
    stopped: session::Stopped<'app, life::Core<'env, 'd, Q, Report>, Parent<'o, 'd, O>>,
) -> session::App<'app, 'env, 'd, O, Report, Q, Pin<&'o mut O>>
where
    O: lending::Resume<'d>,
    Report: event::Report<Event = crate::Reported>,
{
    let (core, backing) = stopped.into_parts();
    // SAFETY: child native finish ended the loans of this exact stopped parent.
    unsafe {
        O::released(lending::Project::<O>::exclusive(
            core.token.pin_mut(backing).project().app,
        ))
    };
    let install = life::Install::new(backing, core.driver_ref());
    session::App {
        core,
        stored: backing,
        install,
    }
}

pub(crate) fn shutdown<'app, 'env: 'd, 'd: 'app, D, S, Q, Report>(
    app: &mut session::App<'app, 'env, 'd, D, Report, Q, S>,
    start: Sample,
) where
    D: executor::raw::App<'d> + 'app,
    S: lending::Project<D>,
    Report: event::Report<Event = crate::Reported>,
{
    let permit = Permit::installed(app);
    let (token, driver, schedule) = app.core.split();
    let turn = schedule.begin_at(start);
    let mut owner = lending::Project::<D>::exclusive(token.pin_mut(app.stored).project().app);
    // SAFETY: the generative client body ended before shutdown of its owner.
    unsafe { D::released(owner.as_mut()) };
    D::shutdown(owner, turn.turn(), driver, permit);
}

pub(crate) fn finish<'app, 'env: 'd, 'd: 'app, D, S, Q, Report>(
    app: session::App<'app, 'env, 'd, D, Report, Q, S>,
    forced: bool,
) -> Ended
where
    D: executor::raw::App<'d>,
    S: lending::Project<D>,
    Report: event::Report<Event = crate::Reported>,
{
    try_finish(app, forced).unwrap_or_else(|cause| cause.terminate())
}

pub(crate) fn try_finish<'app, 'env: 'd, 'd: 'app, D, S, Q, Report>(
    app: session::App<'app, 'env, 'd, D, Report, Q, S>,
    forced: bool,
) -> Result<Ended, life::Failure>
where
    D: executor::raw::App<'d>,
    S: lending::Project<D>,
    Report: event::Report<Event = crate::Reported>,
{
    let session::App {
        core,
        stored,
        install,
        ..
    } = app;
    core.pending = None;
    if forced && D::WATCHDOG {
        core.lifecycle.refresh = None;
    }
    let mut finish = Finish::try_new(&mut core.lifecycle, forced)?;
    let fields = core.token.pin_mut(stored).project();
    D::finish(
        lending::Project::<D>::exclusive(fields.app),
        install,
        &mut finish,
    );
    Ok(finish.disarm())
}
