use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{cell::Cell, net::SocketAddr, ops::ControlFlow, pin::Pin};

use dope_core::{
    driver::{
        life::{self, finish::Finish},
        route::{self, indices::SlotIndex, kind::Any},
        schedule::{self, clock},
        settings::{self, claim::Needs, errors::Claim},
    },
    executor,
};
use dope_manifold::{
    app::env::Bundle,
    client::conn::engine::Machine,
    network::wire::Identity,
    service::{self, discover, sync::Preserve},
    timing::Balanced,
};

use crate::common::{
    Reported,
    contract::codec::{self, errors::Truncated},
    manifold::client::finish::close::{
        members::Net,
        observe::{Events, Session},
    },
};

type Engine<'d> = Machine<
    'd,
    'd,
    route::KeyTag<0>,
    Session<'d, codec::Pending<1>, Truncated>,
    service::Pool<'d, route::KeyTag<0>, Net, Preserve, SocketAddr, 1, discover::Silent<2>>,
    Bundle<Net, Identity, Balanced>,
>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Injection {
    Waiting,
    Queued {
        slot: SlotIndex,
        control: bool,
        connection: bool,
    },
    Done,
}

#[pin_project::pin_project]
pub struct Exhausted<'a, 'd> {
    #[pin]
    pub(crate) inner: Engine<'d>,
    injected: &'a Cell<Injection>,
    due: clock::Deadline<'d>,
    events: &'a Cell<Events<'d>>,
}

impl<'a, 'd> Exhausted<'a, 'd> {
    pub fn new(
        inner: Engine<'d>,
        due: clock::Deadline<'d>,
        injected: &'a Cell<Injection>,
        events: &'a Cell<Events<'d>>,
    ) -> Self {
        Self {
            inner,
            injected,
            due,
            events,
        }
    }
}

impl<'d> executor::raw::Layout<'d> for Exhausted<'_, 'd> {
    type Scope = <Engine<'d> as executor::raw::Layout<'d>>::Scope;
    type ParkPlan = ();
}

// SAFETY: every operation retains the same installed, pinned connector and engine.
unsafe impl<'d> executor::raw::App<'d> for Exhausted<'_, 'd> {
    const ROUTES: settings::Routes = <Engine<'d> as executor::raw::App<'d>>::ROUTES;
    const DISPATCH_ROUTES: settings::Routes =
        <Engine<'d> as executor::raw::App<'d>>::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = <Engine<'d> as executor::raw::App<'d>>::WAKE_ROUTES;
    const COORDS: usize = <Engine<'d> as executor::raw::App<'d>>::COORDS;
    const PARK: bool = true;

    fn admit(app: Pin<&Self>, needs: &mut Needs) -> Result<(), Claim> {
        executor::raw::App::admit(app.project_ref().inner, needs)
    }

    unsafe fn released(app: Pin<&mut Self>) {
        // SAFETY: the projected owner has the same completed client lifetimes.
        unsafe { executor::raw::App::released(app.project().inner) };
    }

    fn install(app: Pin<&mut Self>, install: life::Install<'_, 'd>) {
        executor::raw::App::install(app.project().inner, install);
    }

    fn has_receiver(app: Pin<&Self>, route: route::Route) -> bool {
        executor::raw::App::has_receiver(app.project_ref().inner, route)
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut Finish<'_, 'd, impl Report<Event = Reported>>,
    ) {
        executor::raw::App::finish(app.project().inner, install, finish);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let mut this = app.project();
        match this.injected.get() {
            Injection::Waiting if *this.due <= turn.clock().now() => {
                let observed = Events::snapshot(this.events);
                let retired = observed.closed[0].0;
                let Some(live) = observed.conn.into_iter().find(|conn| *conn != retired) else {
                    return;
                };
                assert!(this.inner.as_mut().try_wake(live).is_ok());
                let slot = live.lane().slot();
                this.injected.set(Injection::Queued {
                    slot,
                    control: false,
                    connection: false,
                });
                let _share = turn.maint().share::<{ schedule::LIMIT }>();
                assert_eq!(turn.maint().remaining(), 1);
                assert!(turn.maint().permit().is_some(), "activation share");
                // SAFETY: projection retains the installed connector and its loans.
                unsafe {
                    executor::raw::App::park(this.inner.as_mut(), turn.reborrow(), &mut *driver)
                };
            }
            Injection::Queued {
                control,
                connection: conn,
                ..
            } => {
                assert!(control && conn, "both ready targets were consumed");
                let before = turn.maint().remaining();
                {
                    let _share = turn.maint().share::<{ schedule::LIMIT }>();
                    assert_eq!(turn.maint().remaining(), 1);
                    // SAFETY: the exact installed owner receives one real maintenance permit.
                    unsafe {
                        executor::raw::App::park(this.inner.as_mut(), turn.reborrow(), &mut *driver)
                    };
                    assert_eq!(turn.maint().remaining(), 0, "quiet dirty head consumed");
                }
                assert_eq!(turn.maint().remaining(), before - 1);
                assert!(
                    turn.maint().remaining() > 0,
                    "unused sibling share refunded"
                );
                this.injected.set(Injection::Done);
            }
            _ => {
                // SAFETY: projection retains the exact installed connector and its loans.
                unsafe {
                    executor::raw::App::park(this.inner.as_mut(), turn.reborrow(), &mut *driver)
                };
            }
        }
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let mut this = app.project();
        if let Injection::Queued {
            slot,
            mut control,
            connection: mut conn,
        } = this.injected.get()
        {
            if target.slot() == slot {
                conn = true;
            } else {
                assert_eq!(target.slot(), SlotIndex::fixed::<2>());
                control = true;
            }
            let handled = {
                let _share = turn.maint().share::<{ schedule::LIMIT }>();
                assert_eq!(turn.maint().remaining(), 1);
                assert!(turn.maint().permit().is_some(), "activation share");
                // SAFETY: projection preserves the canonical target and exact installed engine.
                unsafe {
                    executor::raw::App::activate(
                        this.inner.as_mut(),
                        target,
                        turn.reborrow(),
                        &mut *driver,
                    )
                }
            };
            this.injected.set(Injection::Queued {
                slot,
                control,
                connection: conn,
            });
            handled
        } else {
            // SAFETY: projection preserves the canonical target and exact installed engine.
            unsafe {
                executor::raw::App::activate(
                    this.inner.as_mut(),
                    target,
                    turn.reborrow(),
                    &mut *driver,
                )
            }
        }
    }

    fn dispatch<'event>(
        app: Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        executor::raw::App::dispatch(app.project().inner, event, turn, &mut *driver)
    }

    fn shutdown(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = Reported>>,
    ) {
        executor::raw::App::shutdown(app.project().inner, turn, &mut *driver);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        executor::raw::App::progress::<STOP>(app.project_ref().inner, view, state)
    }
}
