use std::time;

use crate::{
    driver::{result::poll, schedule},
    executor::{
        self,
        drive::{self, clock},
    },
};

pub(super) fn run<'app, 'env: 'd, 'd: 'app, D, C, Q, Report: crate::io::Report>(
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
        let (events, _) = core.dispatch_native::<Q, Q>(pending, observer)?;
        core.activate(None);
        if core.is_quiet(&events) && core.shutdown() {
            match core.sync()? {
                poll::Commit::Drained => return Ok(()),
                poll::Commit::Pending => continue,
            }
        }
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
