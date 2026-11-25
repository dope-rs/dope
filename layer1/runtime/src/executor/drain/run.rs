use std::time;

use clock::{Bound, End, Expiring as _, Time as _};
use dope_core::driver::schedule;
use drive::{clock, turn};
use turn::scope;

use crate::executor::{drain, drive, raw};

pub(crate) fn run<'app, 'd: 'app, D, S, C>(
    mut state: scope::Scope<'_, 'app, 'd, D, S>,
    source: Bound<C, End>,
    mut shutdown: impl FnMut() -> turn::Status,
) -> Result<drain::Outcome, drive::Error>
where
    D: raw::Drain<'d>,
    C: clock::Source,
{
    let tick = source.start();
    let ready = state.next_app(tick, &mut shutdown)?;
    ready.begin_drain();
    loop {
        let tick = match source.tick() {
            Ok(tick) => tick,
            Err(clock::Elapsed) => {
                let tick = source.start();
                let ready = state.next_app(tick, &mut shutdown)?;
                ready.force_drain();
                return Ok(drain::Outcome::Forced);
            }
        };
        let Some(mut idle) = state.next_app(tick, &mut shutdown)?.quiesce()? else {
            continue;
        };
        let mut waits = schedule::Waits::new();
        let drain = idle.drain(Some(&mut waits));
        let span = if idle.is_quiet() {
            if drain.is_continue() && waits.as_ref().is_none() {
                return Ok(drain::Outcome::Quiesced);
            }
            let app = idle.core.progress::<false>(if drain.is_continue() {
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
        idle.wait_for(span, source)?;
    }
}
