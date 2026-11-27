use std::{cell::Cell, net::SocketAddr, ops::ControlFlow, pin::Pin};

use dope_core::{
    driver::{life, route, schedule, schedule::clock, settings},
    executor::raw,
    io,
};
use dope_manifold::{
    app::env::Bundle,
    network::{client::Pool, wire::Identity},
    service::sync::Preserve,
    timing::Balanced,
};

use crate::common::{
    contract::codec,
    manifold::client::finish::close::{
        members::Net,
        observe::{Events, Session},
    },
    scenario::case::Value,
};

type Client<'d> = Pool<
    'd,
    'd,
    route::KeyTag<0>,
    2,
    Value<Session<'d, codec::Pending<1>, codec::errors::Truncated>>,
    Preserve,
    SocketAddr,
    Bundle<Net, Identity, Balanced>,
    1,
>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Injection {
    Waiting,
    Queued {
        slot: route::indices::SlotIndex,
        control: bool,
        connection: bool,
    },
    Done,
}

#[pin_project::pin_project]
pub struct Exhausted<'a, 'd> {
    #[pin]
    pub(crate) inner: Client<'d>,
    injected: &'a Cell<Injection>,
    due: clock::Deadline<'d>,
    events: &'a Cell<Events<'d>>,
}

impl<'a, 'd> Exhausted<'a, 'd> {
    pub fn new(
        inner: Client<'d>,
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

impl<'d> raw::Layout<'d> for Exhausted<'_, 'd> {
    type Scope = <Client<'d> as raw::Layout<'d>>::Scope;
    type ParkPlan = ();
}

// SAFETY: every operation retains the same installed, pinned connector and engine.
unsafe impl<'d> raw::App<'d> for Exhausted<'_, 'd> {
    const ROUTES: settings::Routes = <Client<'d> as raw::App<'d>>::ROUTES;
    const DISPATCH_ROUTES: settings::Routes = <Client<'d> as raw::App<'d>>::DISPATCH_ROUTES;
    const WAKE_ROUTES: settings::Routes = <Client<'d> as raw::App<'d>>::WAKE_ROUTES;
    const COORDS: usize = <Client<'d> as raw::App<'d>>::COORDS;
    const PARK: bool = true;

    fn admit(
        app: Pin<&Self>,
        needs: &mut settings::claim::Needs,
    ) -> Result<(), settings::errors::Claim> {
        raw::App::admit(app.project_ref().inner, needs)
    }

    unsafe fn released(app: Pin<&mut Self>) {
        // SAFETY: the projected owner has the same completed client lifetimes.
        unsafe { raw::App::released(app.project().inner) };
    }

    fn install(app: Pin<&mut Self>, install: life::Install<'_, 'd>) {
        raw::App::install(app.project().inner, install);
    }

    fn has_dispatch_owner(app: Pin<&Self>, route: route::Route) -> bool {
        raw::App::has_dispatch_owner(app.project_ref().inner, route)
    }

    fn finish(
        app: Pin<&mut Self>,
        install: life::Install<'_, 'd>,
        finish: &mut life::finish::Finish<'_, 'd, impl io::Report>,
    ) {
        raw::App::finish(app.project().inner, install, finish);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let mut this = app.project();
        match this.injected.get() {
            Injection::Waiting if *this.due <= turn.clock().now() => {
                let observed = Events::snapshot(this.events);
                let retired = observed.closed[0].0;
                let live = observed
                    .conn
                    .into_iter()
                    .find(|conn| *conn != retired)
                    .expect("retained connection");
                assert!(matches!(
                    this.inner.as_mut().wake(live),
                    dope_manifold::client::app::Wake::Ready
                ));
                let slot = live.lane().slot();
                this.injected.set(Injection::Queued {
                    slot,
                    control: false,
                    connection: false,
                });
                let _share = turn.maint().share::<{ schedule::LIMIT }>();
                assert_eq!(turn.maint().remaining(), 1);
                let _permit = turn.maint().permit().expect("activation share");
                // SAFETY: projection retains the installed connector and its loans.
                unsafe { raw::App::park(this.inner.as_mut(), turn.reborrow(), &mut *driver) };
            }
            Injection::Queued {
                control,
                connection,
                ..
            } => {
                assert!(control && connection, "both ready targets were consumed");
                let before = turn.maint().remaining();
                {
                    let _share = turn.maint().share::<{ schedule::LIMIT }>();
                    assert_eq!(turn.maint().remaining(), 1);
                    // SAFETY: the exact installed owner receives one real maintenance permit.
                    unsafe {
                        raw::App::park(this.inner.as_mut(), turn.reborrow(), &mut *driver)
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
                unsafe { raw::App::park(this.inner.as_mut(), turn.reborrow(), &mut *driver) };
            }
        }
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
        if let Injection::Queued {
            slot,
            mut control,
            mut connection,
        } = this.injected.get()
        {
            if target.slot() == slot {
                connection = true;
            } else {
                assert_eq!(target.slot(), route::indices::SlotIndex::fixed::<2>());
                control = true;
            }
            let handled = {
                let _share = turn.maint().share::<{ schedule::LIMIT }>();
                assert_eq!(turn.maint().remaining(), 1);
                let _permit = turn.maint().permit().expect("activation share");
                // SAFETY: projection preserves the canonical target and exact installed engine.
                unsafe {
                    raw::App::activate(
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
                connection,
            });
            handled
        } else {
            // SAFETY: projection preserves the canonical target and exact installed engine.
            unsafe {
                raw::App::activate(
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
        event: raw::Dispatch<'event, 'd, Self::Scope>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<raw::Dispatch<'event, 'd, Self::Scope>> {
        raw::App::dispatch(app.project().inner, event, turn, &mut *driver)
    }

    fn shutdown(
        app: Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        raw::App::shutdown(app.project().inner, turn, &mut *driver);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        view: raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        raw::App::progress::<STOP>(app.project_ref().inner, view, state)
    }
}
