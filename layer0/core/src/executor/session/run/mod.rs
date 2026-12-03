use crate::{Errno, executor::session};
use std::{ops::ControlFlow, time};

use crate::{
    driver::{
        result::poll,
        schedule::{self, ready},
    },
    executor::{
        self,
        drive::{self, clock, turn::modes},
    },
};

pub(super) fn quiesce<'app, 'env: 'd, 'd: 'app, D, C, Q, Report: crate::io::Report>(
    state: &mut executor::session::App<'app, 'env, 'd, D, Report, Q>,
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
        if matches!(&events, ControlFlow::Continue(poll::Drain::Drained)) && core.quiet() && {
            let mut waits = schedule::Waits::new();
            core.progress::<true>(Some(&mut waits)).is_continue() && waits.as_ref().is_none()
        } {
            match core.sync()? {
                poll::Commit::Drained => return Ok(()),
                poll::Commit::Pending => continue,
            }
        }
        modes::Mode::park(&mut core);
        if !core.quiesce(events)? {
            continue;
        }
        let mut waits = schedule::Waits::new();
        let progress = core.progress::<true>(Some(&mut waits));
        let span = if core.quiet() && progress.is_continue() {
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
