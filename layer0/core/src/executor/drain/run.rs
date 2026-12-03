use std::time;

use crate::{
    driver::schedule::{self, ready},
    executor::{
        self, drain,
        drive::{
            self,
            clock::{self, Bound, End, Time as _},
            turn::modes,
        },
        raw,
    },
};

pub(crate) fn run<'app, 'env: 'd, 'd: 'app, D, Q, Report: crate::io::Report>(
    state: &mut executor::session::App<'app, 'env, 'd, D, Report, Q>,
    source: Bound<End>,
) -> Result<drain::Outcome, drive::Error>
where
    D: raw::Drain<'d>,
    Q: executor::Startup,
{
    let observer = state.core.source;
    {
        let (mut core, pending) = state.begin(source.start());
        let (_events, _shutdown) = core.dispatch::<Q, Q>(pending, observer)?;
        ready::activate(&mut core, None);
        D::begin(
            core.mode.token.pin_mut(core.mode.stored).project().app,
            core.turn.turn(),
            &mut *core.driver,
        );
    }
    loop {
        let tick = match source.elapsed() {
            Ok(tick) => tick,
            Err(clock::Elapsed) => {
                let (mut core, pending) = state.begin(source.start());
                let (_events, _shutdown) = core.dispatch::<Q, Q>(pending, observer)?;
                ready::activate(&mut core, None);
                D::force(
                    core.mode.token.pin_mut(core.mode.stored).project().app,
                    core.turn.turn(),
                    &mut *core.driver,
                );
                return Ok(drain::Outcome::Forced);
            }
        };
        let (mut core, pending) = state.begin(tick);
        let (events, _) = core.dispatch::<Q, Q>(pending, observer)?;
        ready::activate(&mut core, None);
        modes::Mode::park(&mut core);
        if !core.quiesce(events)? {
            continue;
        }
        let mut waits = schedule::Waits::new();
        let drain = <D as raw::Drain<'d>>::progress(
            core.mode
                .token
                .borrow_pin(core.mode.stored)
                .project_ref()
                .app,
            &core.driver.local.region.0,
            Some(&mut waits),
        );
        let span = if core.quiet() {
            if drain.is_continue() && waits.as_ref().is_none() {
                return Ok(drain::Outcome::Quiesced);
            }
            let app = core.progress::<false>(if drain.is_continue() {
                Some(&mut waits)
            } else {
                None
            });
            if app.is_break() || drain.is_break() {
                Some(time::Duration::ZERO)
            } else {
                match waits.as_ref() {
                    Some(schedule::Wait::Until(due)) => Some(source.timeout(*due)),
                    _ => None,
                }
            }
        } else {
            Some(time::Duration::ZERO)
        };
        core.wait_for(span, source)?;
    }
}
