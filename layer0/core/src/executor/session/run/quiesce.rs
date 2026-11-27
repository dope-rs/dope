use std::time;

use crate::{
    driver::{result::poll, schedule},
    executor::{
        self,
        drive::{self, clock, turn::scope},
    },
};

pub(super) fn run<'app, 'd: 'app, D, S, C, Q, Report: crate::io::Report>(
    mut state: scope::Scope<'_, 'app, 'd, D, S, Report>,
    source: C,
    observer: &Q,
) -> Result<(), drive::Error>
where
    D: executor::raw::App<'d>,
    C: clock::Time,
    Q: executor::Startup,
{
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
