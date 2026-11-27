use std::ops::ControlFlow;

use crate::executor::{
    self,
    drive::{self, clock, turn::scope},
};

pub(crate) fn run<'app, 'd: 'app, D, S, C, Q, Report: crate::io::Report>(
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
        let tick = source.tick()?;
        let (mut core, pending) = state.begin(tick);
        let (events, status) = core.dispatch_native::<Q, Q>(pending, observer)?;
        core.activate(None);
        match core.park(events, status)? {
            ControlFlow::Break(()) => return Ok(()),
            ControlFlow::Continue(true) => core.wait(source)?,
            ControlFlow::Continue(false) => {}
        }
    }
}
