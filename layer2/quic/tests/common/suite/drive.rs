use crate::common::Reported;
use dope::core::{
    control,
    dope_sys::io::reactor::event::Report,
    executor::{Startup, drive, drive::clock::Input, session::App},
};
use std::{ops::ControlFlow, time::Duration};

pub(crate) const WAIT: Duration = Duration::from_millis(10);

pub(crate) struct Step<'s, 'd: 's, D: control::raw::Project<'d> + 's>(
    pub D::View<'s>,
    pub control::Step<'s, 'd>,
);

pub(crate) fn once<'d, D: control::raw::Project<'d>, T>(
    app: &mut App<'_, '_, 'd, D, impl Report<Event = Reported>, impl Startup>,
    source: impl Input<'d> + Copy,
    wait: Duration,
    action: impl for<'s> FnOnce(Step<'s, 'd, D>) -> T,
) -> Result<T, drive::Error> {
    run(app, source, wait, action, |action, step| {
        ControlFlow::Break(action(step))
    })
}

pub(crate) fn wait_for<'d, D: control::raw::Project<'d>>(
    app: &mut App<'_, '_, 'd, D, impl Report<Event = Reported>, impl Startup>,
    source: impl Input<'d> + Copy,
    wait: Duration,
    mut ready: impl for<'s> FnMut(Step<'s, 'd, D>) -> bool,
) -> Result<(), drive::Error> {
    until(app, source, wait, |step| ready(step).then_some(()))
}

pub(crate) fn until<'d, D: control::raw::Project<'d>, T>(
    app: &mut App<'_, '_, 'd, D, impl Report<Event = Reported>, impl Startup>,
    source: impl Input<'d> + Copy,
    wait: Duration,
    mut observe: impl for<'s> FnMut(Step<'s, 'd, D>) -> Option<T>,
) -> Result<T, drive::Error> {
    run(app, source, wait, (), |(), step| match observe(step) {
        Some(value) => ControlFlow::Break(value),
        None => ControlFlow::Continue(()),
    })
}

pub(crate) fn run<'d, D: control::raw::Project<'d>, S, T>(
    app: &mut App<'_, '_, 'd, D, impl Report<Event = Reported>, impl Startup>,
    source: impl Input<'d> + Copy,
    wait: Duration,
    mut state: S,
    mut poll: impl for<'s> FnMut(S, Step<'s, 'd, D>) -> ControlFlow<T, S>,
) -> Result<T, drive::Error> {
    loop {
        let mut turn = app.turn(source)?;
        let outcome = match turn.step() {
            Some((owner, step)) => poll(state, Step(owner, step)),
            None => ControlFlow::Continue(state),
        };
        match outcome {
            ControlFlow::Break(value) => {
                turn.finish()?;
                return Ok(value);
            }
            ControlFlow::Continue(next) => state = next,
        }
        turn.wait(source, wait)?;
    }
}
