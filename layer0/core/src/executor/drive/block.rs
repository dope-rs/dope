use dope_sys::{engine::Pending as _, io::reactor::event};
use o3::base::num::Epoch;
use std::{ops::ControlFlow, time};

use crate::driver::{self, result::poll, route::indices, schedule::ready};
use drive::{clock, clock::Time as _, turn};
use turn::{routes, scope};

use crate::executor::{self, boot, drive};

pub(crate) fn run_boot<'run, 'd, R, Q, Report: event::Report<Event = crate::Reported>>(
    state: Result<scope::Boot<'run, 'd, Report>, drive::Error>,
    mut root: R,
    observer: &Q,
) -> Result<R::Output, drive::Error>
where
    R: boot::Root<'d>,
    Q: executor::Startup,
{
    let mut state = state?;
    let slot = make_slot(state.driver_ref())?;
    let source = clock::wall();
    let wake = slot.target();
    let driver = state.driver_ref();
    let mut cause = boot::Cause::Start;
    loop {
        let tick = source.start();
        let mut core = state.begin(tick);
        let (events, status) = core.dispatch::<Q, Q>((), observer)?;
        let observed = slot.take();
        if matches!(cause, boot::Cause::Start) || matches!(observed, ready::Readiness::Ready) {
            let context = boot::Context::new(wake, core.turn.turn().app(), cause);
            match R::poll(root, context) {
                boot::Poll::Pending(next) => root = next,
                boot::Poll::Ready(output) => {
                    let mut events = events;
                    let mut status = status;
                    return 'finish: loop {
                        let idle = match core.park(events, status) {
                            Ok(ControlFlow::Continue(idle)) => idle,
                            Ok(ControlFlow::Break(())) => break Err(drive::Error::Shutdown),
                            Err(error) => break Err(error.into()),
                        };
                        if idle {
                            'wait: {
                                let span = if driver.has_deferred() {
                                    Some(time::Duration::ZERO)
                                } else {
                                    let Some(deadline) = driver.timer().earliest() else {
                                        match core.sync() {
                                            Ok(poll::Commit::Drained) => {
                                                break 'finish Ok(output);
                                            }
                                            Ok(poll::Commit::Pending) => break 'wait,
                                            Err(error) => break 'finish Err(error.into()),
                                        }
                                    };
                                    if core.is_quiet() {
                                        Some(source.timeout(deadline))
                                    } else {
                                        Some(time::Duration::ZERO)
                                    }
                                };
                                if let Err(error) = core.wait_for(span, source) {
                                    break 'finish Err(error.into());
                                }
                            }
                        }
                        drop(core);
                        core = state.begin(source.start());
                        (events, status) = match core.dispatch::<Q, Q>((), observer) {
                            Ok(result) => result,
                            Err(error) => break Err(error),
                        };
                        let _ready = slot.take();
                    };
                }
            }
        }
        cause = boot::Cause::Wake;
        let idle = match core.park(events, status) {
            Ok(ControlFlow::Continue(idle)) => idle,
            Ok(ControlFlow::Break(())) => {
                return Err(drive::Error::Shutdown);
            }
            Err(error) => return Err(error.into()),
        };
        if !idle {
            continue;
        }
        let span = if core.is_quiet() && !driver.has_deferred() {
            driver.timer().earliest().map(|due| source.timeout(due))
        } else {
            Some(time::Duration::ZERO)
        };
        core.wait_for(span, source)?;
    }
}

pub(in crate::executor) fn make_slot<'d>(
    driver: driver::Reference<'d>,
) -> Result<ready::Slot<'d, routes::Wake>, drive::Error> {
    let target = driver
        .targets::<routes::Wake>()
        .bind(indices::SlotIndex::ZERO, Epoch::INITIAL);
    Ok(driver.ready().make_slot(target.dispatch())?)
}
