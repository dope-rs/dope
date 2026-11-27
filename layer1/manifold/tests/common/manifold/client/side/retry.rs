use std::{cell::Cell, marker::PhantomData, ops::ControlFlow, pin::Pin, task};

use dope_core::{
    driver::{
        life,
        route::{self, KeyTag},
        schedule, settings,
    },
    executor::raw,
    io,
};
use dope_manifold::client::{
    conn,
    side::{self, registry},
};
use dope_test::harness::signals::LocalGateRef;
use o3::buffer::storage::Shared;

use super::Intent;
use crate::common::manifold::client::finish::close::observe::Events;

enum Phase {
    Waiting,
    Native,
    Running,
    Stopping,
}

#[pin_project::pin_project]
pub struct Retry<'a, 'd, M> {
    #[pin]
    inner: M,
    registry: &'a registry::Registry<'d, Intent<'d>>,
    events: &'a Cell<Events<'d>>,
    done: LocalGateRef<'a>,
    phase: Phase,
    pending: [Option<conn::Id<'d, KeyTag<0>>>; 2],
}

impl<'a, 'd, M> Retry<'a, 'd, M> {
    pub fn new(
        inner: M,
        registry: &'a registry::Registry<'d, Intent<'d>>,
        events: &'a Cell<Events<'d>>,
        done: LocalGateRef<'a>,
    ) -> Self {
        Self {
            inner,
            registry,
            events,
            done,
            phase: Phase::Waiting,
            pending: [None; 2],
        }
    }
}

impl<'d, M: raw::Layout<'d>> raw::Layout<'d> for Retry<'_, 'd, M> {
    type Scope = M::Scope;
    type ParkPlan = ();
}

// SAFETY: all operations retain the same installed, pinned connector. The test
// advances its phases without polling the reactor or moving retained storage.
unsafe impl<'d, M> raw::App<'d> for Retry<'_, 'd, M>
where
    M: raw::App<'d, Scope = PhantomData<KeyTag<0>>, ParkPlan = ()>,
{
    const ROUTES: settings::Routes = M::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = M::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = M::WAKE_ROUTES;
    const COORDS: usize = M::COORDS;
    const PARK: bool = true;

    fn admit(
        app: Pin<&Self>,
        needs: &mut settings::claim::Needs,
    ) -> Result<(), settings::errors::Claim> {
        M::admit(app.project_ref().inner, needs)
    }

    unsafe fn released(app: Pin<&mut Self>) {
        // SAFETY: the projected owner has the same completed client lifetimes.
        unsafe { M::released(app.project().inner) };
    }

    fn install(app: Pin<&mut Self>, install: life::Install<'_, 'd>) {
        M::install(app.project().inner, install);
    }

    fn has_dispatch_owner(app: Pin<&Self>, route: route::Route) -> bool {
        M::has_dispatch_owner(app.project_ref().inner, route)
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        M::finish(app.project().inner, install, finish);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let mut this = app.project();
        // SAFETY: projection retains the exact installed owner and its loans.
        unsafe { M::park(this.inner.as_mut(), turn.reborrow(), &mut *driver) };
        if matches!(this.phase, Phase::Waiting)
            && turn.maint().remaining() >= 16
            && turn.app().remaining() >= 4
        {
            let observed = this.events.take();
            let targets = match observed.conn.as_slice() {
                [first, second] => Some([*first, *second]),
                _ => None,
            };
            this.events.set(observed);
            if let Some(targets) = targets {
                let ready = this.registry.ready_target().expect("side registry ready");
                for target in targets {
                    assert!(
                        this.registry
                            .try_reserve(
                                Intent {
                                    target,
                                    payload: Shared::try_copy(b"old")
                                        .expect("initial side payload"),
                                },
                                ready.into()
                            )
                            .is_ok()
                    );
                }
                let before = turn.app().remaining();
                // SAFETY: both native creations remain in this installed owner.
                unsafe { M::park(this.inner.as_mut(), turn.reborrow(), &mut *driver) };
                assert_eq!(
                    before - turn.app().remaining(),
                    2,
                    "both initial requests submitted"
                );
                for target in targets {
                    this.registry.abandon(target);
                }
                // SAFETY: cancellation returns authority but retains both native cells.
                unsafe { M::park(this.inner.as_mut(), turn.reborrow(), &mut *driver) };
                for target in targets {
                    assert!(
                        this.registry
                            .try_reserve(
                                Intent {
                                    target,
                                    payload: Shared::try_copy(b"cancel")
                                        .expect("replacement side payload"),
                                },
                                ready.into()
                            )
                            .is_ok(),
                        "cancelled registry slot returned"
                    );
                }
                let before = turn.app().remaining();
                // SAFETY: no CQE has been dispatched, so both native slots remain busy.
                unsafe { M::park(this.inner.as_mut(), turn.reborrow(), &mut *driver) };
                assert_eq!(
                    before - turn.app().remaining(),
                    2,
                    "both replacements attempted"
                );
                for target in targets {
                    assert!(this.registry.poll(target, ready.into()).is_pending());
                }
                *this.pending = targets.map(Some);
                *this.phase = Phase::Native;
            }
        }
        if matches!(this.phase, Phase::Running)
            && let Some(ready) = this.registry.ready_target()
        {
            for pending in &mut *this.pending {
                if let Some(target) = *pending
                    && let task::Poll::Ready(result) = this.registry.poll(target, ready.into())
                {
                    assert!(result.is_ok(), "native side request completes");
                    *pending = None;
                    this.done.hit();
                }
            }
            if this.pending.iter().all(Option::is_none) {
                *this.phase = Phase::Stopping;
                ready.wake();
            }
        }
    }

    fn dispatch<'event>(
        owner: Pin<&mut Self>,
        done: raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        let mut this = owner.project();
        let check = matches!(this.phase, Phase::Native)
            && matches!(done.as_ref(), io::event::Kind::Socket(_));
        let result = M::dispatch(
            this.inner.as_mut(),
            done,
            turn.reborrow(),
            &mut *driver,
        );
        if check {
            assert!(result.is_continue(), "native creation consumed");
            assert!(turn.maint().remaining() >= 2, "retry quota available");
            for limit in [0, 1] {
                {
                    let _share = turn.maint().share::<{ schedule::LIMIT }>();
                    if limit == 0 {
                        while turn.maint().permit().is_some() {}
                    }
                    assert_eq!(turn.maint().remaining(), limit);
                    let before = turn.app().remaining();
                    // SAFETY: the same pinned owner retains every native loan;
                    // no native dispatch or unrestricted activation intervenes.
                    unsafe { M::park(this.inner.as_mut(), turn.reborrow(), &mut *driver) };
                    assert_eq!(
                        turn.app().remaining(),
                        before,
                        "partial retry promotion must not submit"
                    );
                    assert!(
                        M::progress::<false>(
                            this.inner.as_ref(),
                            raw::Progress::new(driver.context().regions_mut(), turn.clock()),
                            None,
                        )
                        .is_break(),
                        "unpromoted due retries remain runnable"
                    );
                }
            }
            *this.phase = Phase::Running;
        }
        result
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, route::kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        let mut this = app.project();
        if matches!(this.phase, Phase::Stopping)
            && let Some(ready) = this.registry.ready_target()
        {
            let observed = this.events.take();
            let targets: [_; 2] = observed
                .conn
                .as_slice()
                .try_into()
                .expect("two primary targets");
            this.events.set(observed);
            for target in targets {
                assert!(
                    this.registry
                        .try_reserve(
                            Intent {
                                target,
                                payload: Shared::try_copy(b"closed")
                                    .expect("closed intake payload"),
                            },
                            ready.into()
                        )
                        .is_ok()
                );
            }
            {
                let _share = turn.maint().share::<{ schedule::LIMIT }>();
                while turn.maint().permit().is_some() {}
                M::shutdown(this.inner.as_mut(), turn.reborrow(), &mut *driver);
            }
            let before = turn.app().remaining();
            // SAFETY: this is the actual delivered target for the same pinned engine.
            let handled = unsafe {
                M::activate(
                    this.inner.as_mut(),
                    target,
                    turn.reborrow(),
                    &mut *driver,
                )
            };
            assert_eq!(
                turn.app().remaining(),
                before,
                "closed intake must not submit"
            );
            M::shutdown(this.inner.as_mut(), turn.reborrow(), &mut *driver);
            for target in targets {
                assert!(matches!(
                    this.registry.poll(target, ready.into()),
                    task::Poll::Ready(Err(side::Error::IntakeClosed))
                ));
                this.done.hit();
            }
            return handled;
        }
        // SAFETY: projection preserves the actual target and installed owner.
        unsafe { M::activate(this.inner, target, turn, &mut *driver) }
    }

    fn shutdown(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        M::shutdown(app.project().inner, turn, &mut *driver);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        M::progress::<STOP>(app.project_ref().inner, view, state)
    }
}
