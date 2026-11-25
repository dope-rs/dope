use std::time;

use dope_core::driver::{result::poll, schedule};
use drive::{clock, turn};
use turn::scope;

use crate::executor::{self, drive};

pub(super) fn run<'app, 'd: 'app, D, S, C>(
    mut state: scope::Scope<'_, 'app, 'd, D, S>,
    source: C,
    mut shutdown: impl FnMut() -> turn::Status,
) -> Result<(), drive::Error>
where
    D: executor::raw::App<'d>,
    C: clock::Time,
{
    loop {
        let tick = source.quiesce()?;
        let ready = state.next_app(tick, &mut shutdown)?;
        if ready.is_quiet() && ready.shutdown() {
            match ready.sync()? {
                poll::Commit::Drained => return Ok(()),
                poll::Commit::Pending => continue,
            }
        }
        let Some(mut idle) = ready.quiesce()? else {
            continue;
        };
        let mut waits = schedule::Waits::new();
        let progress = idle.core.progress::<true>(Some(&mut waits));
        let span = if idle.is_quiet() && progress.is_continue() {
            match waits.as_ref() {
                None => match idle.sync()? {
                    poll::Commit::Drained => return Ok(()),
                    poll::Commit::Pending => continue,
                },
                Some(schedule::Wait::Event(_)) => None,
                Some(schedule::Wait::Until(due)) => Some(source.timeout(*due)),
            }
        } else {
            Some(time::Duration::ZERO)
        };
        idle.wait_for(span, source)?;
    }
}
