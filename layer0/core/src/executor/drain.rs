use std::time;

use dope_sys::{engine::Mode, io::reactor::event};

use crate::{
    driver::schedule::{self, ready},
    executor::{
        self,
        drive::{
            self,
            clock::{self, Bound, End, Time as _},
        },
        session,
    },
    topology::lending,
};

pub(crate) fn run<
    'app,
    'env: 'd,
    'd: 'app,
    D,
    C,
    Q,
    Report: event::Report<Event = crate::Reported>,
>(
    state: &mut session::App<'app, 'env, 'd, D, Report, Q>,
    source: Bound<End, C>,
) -> Result<Outcome, drive::Error>
where
    D: executor::raw::Drain<'d>,
    C: clock::Time,
    Q: executor::Startup,
{
    let observer = state.core.source;
    {
        let (mut core, pending) = state.begin(source.start());
        let (_events, _status) = core.dispatch::<Q, Q>(pending, observer)?;
        ready::activate(&mut core, None);
        D::begin(
            lending::raw::Project::exclusive(
                core.mode.token.pin_mut(core.mode.stored).project().app,
            ),
            core.turn.turn(),
            &mut *core.driver,
        );
    }
    loop {
        let tick = match source.elapsed() {
            Ok(tick) => tick,
            Err(clock::Elapsed) => {
                let (mut core, pending) = state.begin(source.start());
                let (_events, _status) = core.dispatch::<Q, Q>(pending, observer)?;
                ready::activate(&mut core, None);
                D::force(
                    lending::raw::Project::exclusive(
                        core.mode.token.pin_mut(core.mode.stored).project().app,
                    ),
                    core.turn.turn(),
                    &mut *core.driver,
                );
                return Ok(Outcome::Forced);
            }
        };
        let (mut core, pending) = state.begin(tick);
        let (events, _) = core.dispatch::<Q, Q>(pending, observer)?;
        ready::activate(&mut core, None);
        <_ as Mode<'d>>::park(&mut core);
        if !core.quiesce(events)? {
            continue;
        }
        let mut waits = schedule::Waits::new();
        let drain = <D as executor::raw::Drain<'d>>::progress(
            lending::raw::Project::shared(
                core.mode
                    .token
                    .borrow_pin(core.mode.stored)
                    .project_ref()
                    .app,
            ),
            &core.driver.local.region.0,
            Some(&mut waits),
        );
        let span = if core.is_quiet() {
            if drain.is_continue() && waits.as_ref().is_none() {
                return Ok(Outcome::Quiesced);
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

#[derive(Clone, Copy, Eq, PartialEq)]
pub enum Outcome {
    Quiesced,
    Forced,
}

#[must_use]
pub struct Report<Q> {
    request: executor::Requested<Q>,
    outcome: Outcome,
}

impl<Q> Report<Q> {
    pub(crate) const fn new(request: executor::Requested<Q>, outcome: Outcome) -> Self {
        Self { request, outcome }
    }

    pub const fn outcome(&self) -> Outcome {
        self.outcome
    }

    pub fn into_parts(self) -> (executor::Requested<Q>, Outcome) {
        (self.request, self.outcome)
    }
}
