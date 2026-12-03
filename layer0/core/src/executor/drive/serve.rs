use dope_sys::io::reactor::event;
use std::ops::ControlFlow;

use crate::{
    driver::schedule::ready,
    executor::{
        self,
        drive::{self, clock},
        session,
    },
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
    source: C,
) -> Result<(), drive::Error>
where
    D: executor::raw::App<'d>,
    C: clock::Time,
    Q: executor::Startup,
{
    let observer = state.core.source;
    loop {
        let tick = source.tick()?;
        let (mut core, pending) = state.begin(tick);
        let (events, status) = core.dispatch::<Q, Q>(pending, observer)?;
        ready::activate(&mut core, None);
        match core.park(events, status)? {
            ControlFlow::Break(()) => return Ok(()),
            ControlFlow::Continue(true) => core.wait_native(source)?,
            ControlFlow::Continue(false) => {}
        }
    }
}
