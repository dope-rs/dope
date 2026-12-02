use o3::mem::slot;
use std::{mem::MaybeUninit, ops::ControlFlow, pin, task, time};

use crate::driver::{self, result::poll, route, route::indices, schedule::ready};
use drive::{clock, clock::Time as _, turn};
use turn::{routes, scope};

use crate::executor::{self, boot, drive, root};

enum Attempt<R, O> {
    Complete(Result<O, drive::Error>),
    Cancel(R, drive::Error),
}

enum Outcome<O> {
    Complete(O),
    Shutdown(Option<O>),
}

impl<O> Outcome<O> {
    fn complete(self) -> Result<O, drive::Error> {
        match self {
            Self::Complete(output) => Ok(output),
            Self::Shutdown(_) => Err(drive::Error::Shutdown),
        }
    }
}

impl<R, O> Attempt<R, O> {
    fn finish<'d>(self) -> Result<O, drive::Error>
    where
        R: boot::Root<'d, Output = O>,
    {
        match self {
            Self::Complete(result) => result,
            Self::Cancel(root, source) => {
                R::cancel(root);
                Err(source)
            }
        }
    }
}

pub(crate) fn run_boot<'run, 'd, R, Q, Report: crate::io::Report>(
    state: Result<scope::Boot<'run, 'd, Report>, drive::Error>,
    mut root: R,
    observer: &Q,
) -> Result<R::Output, drive::Error>
where
    R: boot::Root<'d>,
    Q: executor::Startup,
{
    'run: {
        let mut state = match state {
            Ok(state) => state,
            Err(error) => break 'run Attempt::Cancel(root, error),
        };
        let slot = match make_slot(state.driver_ref()) {
            Ok(slot) => slot,
            Err(error) => break 'run Attempt::Cancel(root, error),
        };
        let source = clock::wall();
        let wake = slot.target();
        let driver = state.driver_ref();
        let mut cause = boot::Cause::Start;
        loop {
            let tick = source.start();
            let mut core = state.begin(tick);
            let (events, status) = match core.dispatch_native::<Q, Q>((), observer) {
                Ok(result) => result,
                Err(source) => break 'run Attempt::Cancel(root, source),
            };
            let observed = slot.take();
            if matches!(cause, boot::Cause::Start) || matches!(observed, ready::Readiness::Ready) {
                let context = boot::Context::new(wake, core.turn.turn().app(), cause);
                match R::poll(root, context) {
                    boot::Poll::Pending(next) => root = next,
                    boot::Poll::Ready(output) => {
                        let mut events = events;
                        let mut status = status;
                        break 'run Attempt::Complete('finish: loop {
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
                                        if core.quiet() {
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
                            (events, status) = match core.dispatch_native::<Q, Q>((), observer) {
                                Ok(result) => result,
                                Err(error) => break Err(error),
                            };
                            // Clear late readiness without polling the completed root again.
                            let _ready = slot.take();
                        });
                    }
                }
            }
            cause = boot::Cause::Wake;
            let idle = match core.park(events, status) {
                Ok(ControlFlow::Continue(idle)) => idle,
                Ok(ControlFlow::Break(())) => {
                    break 'run Attempt::Cancel(root, drive::Error::Shutdown);
                }
                Err(error) => break 'run Attempt::Cancel(root, error.into()),
            };
            if !idle {
                continue;
            }
            let span = if core.quiet() && !driver.has_deferred() {
                driver.timer().earliest().map(|due| source.timeout(due))
            } else {
                Some(time::Duration::ZERO)
            };
            if let Err(error) = core.wait_for(span, source) {
                break 'run Attempt::Cancel(root, error.into());
            }
        }
    }
    .finish()
}

fn make_slot<'d>(
    driver: driver::Reference<'d>,
) -> Result<ready::Slot<'d, routes::Wake>, drive::Error> {
    let target = driver
        .targets::<routes::Wake>()
        .bind(indices::SlotIndex::ZERO, route::Epoch::INITIAL);
    Ok(driver.ready().make_slot(target.dispatch())?)
}

impl<'app, 'env: 'd, 'd: 'app, D, Q, Report: crate::io::Report>
    executor::session::App<'app, 'env, 'd, D, Report, Q>
where
    D: executor::raw::App<'d>,
    Q: executor::Startup,
{
    pub(crate) fn drive_with<R, C, O>(
        &mut self,
        source: C,
        root: R,
        observer: &O,
    ) -> Result<R::Output, drive::Error>
    where
        R: root::Root<'d>,
        C: clock::Time,
        O: executor::Startup<Q>,
    {
        self.poll_root(source, root, observer)?.complete()
    }

    pub fn drive_until<R>(
        &mut self,
        root: R,
    ) -> Result<ControlFlow<R::Output, executor::Requested<Q>>, drive::Error>
    where
        R: root::Root<'d>,
    {
        let observer = self.core.source;
        Ok(match self.poll_root(clock::wall(), root, observer)? {
            Outcome::Complete(output) | Outcome::Shutdown(Some(output)) => {
                ControlFlow::Break(output)
            }
            Outcome::Shutdown(None) => ControlFlow::Continue(executor::Requested::new()),
        })
    }

    pub(crate) fn complete_with<C, O>(
        &mut self,
        source: C,
        observer: &O,
    ) -> Result<ControlFlow<()>, drive::Error>
    where
        C: clock::Time,
        O: executor::Startup<Q>,
    {
        loop {
            let tick = source.tick()?;
            let (mut core, pending) = self.begin(tick);
            let (events, status) = core.dispatch_native::<Q, O>(pending, observer)?;
            core.activate(None);
            match core.complete::<C>(events, status)? {
                ControlFlow::Break(()) => return Ok(ControlFlow::Break(())),
                ControlFlow::Continue(true) => return Ok(ControlFlow::Continue(())),
                ControlFlow::Continue(false) => {}
            }
        }
    }

    fn poll_root<R, C, O>(
        &mut self,
        source: C,
        root: R,
        observer: &O,
    ) -> Result<Outcome<R::Output>, drive::Error>
    where
        R: root::Root<'d>,
        C: clock::Time,
        O: executor::Startup<Q>,
    {
        let slot = make_slot(self.driver_ref())?;
        let wake = slot.target();
        let mut place = MaybeUninit::uninit();
        let mut root = slot::raw::Vacant::new(&mut place).insert(root);
        let mut first = true;
        loop {
            let tick = source.tick()?;
            let (mut core, pending) = self.begin(tick);
            let events;
            let status;
            let output = 'poll: {
                let admission = core.turn.turn().app().lease();
                (events, status) = core.dispatch_native::<Q, O>(pending, observer)?;
                let mut observed = slot.take();
                core.activate(Some((&slot, &mut observed)));
                if !first && !matches!(observed, ready::Readiness::Ready) {
                    drop(admission);
                    break 'poll task::Poll::Pending;
                }
                if R::ADMITTED {
                    let Some(admission) = admission else {
                        wake.wake();
                        break 'poll task::Poll::Pending;
                    };
                    let _permit = admission.commit();
                } else {
                    drop(admission);
                }
                // SAFETY: this final slot retains R at the same address through Drop.
                let pinned = unsafe { pin::Pin::new_unchecked(root.get_mut()) };
                R::poll(root::Context::new(
                    pinned,
                    wake,
                    core.turn.turn().app(),
                    core.driver.context(),
                ))
            };
            first = false;
            match output {
                task::Poll::Ready(output) => {
                    drop(root);
                    let state = core.complete::<C>(events, status)?;
                    drop(core);
                    let state = match state {
                        ControlFlow::Break(()) => ControlFlow::Break(()),
                        ControlFlow::Continue(true) => ControlFlow::Continue(()),
                        ControlFlow::Continue(false) => self.complete_with(source, observer)?,
                    };
                    return Ok(match state {
                        ControlFlow::Break(()) => Outcome::Shutdown(Some(output)),
                        ControlFlow::Continue(()) => Outcome::Complete(output),
                    });
                }
                task::Poll::Pending => match core.park(events, status)? {
                    ControlFlow::Break(()) => return Ok(Outcome::Shutdown(None)),
                    ControlFlow::Continue(true) => core.wait_native(source)?,
                    ControlFlow::Continue(false) => {}
                },
            }
        }
    }
}
