use crate::{Errno, executor::session};
use std::{ops::ControlFlow, time};

use dope_sys::{engine, engine::Mode, io::reactor::event};

use crate::{
    driver::{
        result::poll,
        schedule::{self, ready},
    },
    executor::{
        self,
        drive::{self, clock},
    },
    topology::lending,
};

pub(super) fn quiesce<
    'app,
    'env: 'd,
    'd: 'app,
    D,
    C,
    Q,
    Report: event::Report<Event = crate::Reported>,
>(
    state: &mut session::App<'app, 'env, 'd, D, Report, Q, impl lending::raw::Project<App = D>>,
    source: C,
) -> Result<(), drive::Error>
where
    D: executor::raw::App<'d>,
    C: clock::Time,
    Q: executor::Startup,
{
    let observer = state.core.source;
    loop {
        let tick = source.quiesce()?;
        let (mut core, pending) = state.begin(tick);
        let (events, _) = core.dispatch::<Q, Q>(pending, observer)?;
        ready::activate(&mut core, None);
        if matches!(&events, ControlFlow::Continue(engine::Drain::Drained)) && core.is_quiet() && {
            let mut waits = schedule::Waits::new();
            core.progress::<true>(Some(&mut waits)).is_continue() && waits.as_ref().is_none()
        } {
            match core.sync()? {
                poll::Commit::Drained => return Ok(()),
                poll::Commit::Pending => continue,
            }
        }
        <_ as Mode<'d>>::park(&mut core);
        if !core.quiesce(events)? {
            continue;
        }
        let mut waits = schedule::Waits::new();
        let progress = core.progress::<true>(Some(&mut waits));
        let span = if core.is_quiet() && progress.is_continue() {
            match waits.as_ref() {
                None => match core.sync()? {
                    poll::Commit::Drained => return Ok(()),
                    poll::Commit::Pending => continue,
                },
                Some(schedule::Wait::Event(_)) => None,
                Some(schedule::Wait::Until(due)) => Some(source.timeout(*due)),
            }
        } else {
            Some(time::Duration::ZERO)
        };
        core.wait_for(span, source)?;
    }
}

pub(crate) fn reported<R, X>(output: R, disarm: Option<Errno>) -> Result<R, session::Error<R, X>> {
    match disarm {
        None => Ok(output),
        Some(cause) => Err(session::Error::Quiesce {
            output,
            drive: drive::Error::TimerDisarm(cause),
            disarm: None,
        }),
    }
}
