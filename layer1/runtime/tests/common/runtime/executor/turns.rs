use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{cell::Cell, marker, ops::ControlFlow, pin, rc::Rc, task::Poll, thread, time::Instant};

use dope_core::driver::{
    life,
    route::{self, KeyTag, kind},
    schedule::{self, ready::Slot},
    settings,
};
use dope_core::executor::{self, root};
use dope_runtime::shutdown;

pub struct Cascade<'d> {
    pub ready: Slot<'d, KeyTag<254>>,
    pub polls: Rc<Cell<Option<usize>>>,
    pub first: Rc<Cell<Option<usize>>>,
    pub stop: usize,
}

impl<'d> executor::raw::Layout<'d> for Cascade<'d> {
    type Scope = marker::PhantomData<KeyTag<254>>;
    type ParkPlan = ();
}

/// SAFETY: the exact ready owner and its admitted route stay in this pinned application.
unsafe impl<'d> executor::raw::App<'d> for Cascade<'d> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<254>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let this = app.get_mut();
        let polls = this.polls.get().and_then(|polls| polls.checked_add(1));
        this.polls.set(polls);
        if polls.is_some_and(|polls| polls < this.stop) {
            this.ready.activate();
        }
        ControlFlow::Break(())
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        if app.first.get().is_none() {
            app.first.set(app.polls.get());
        }
    }
}

pub struct Clock<'d> {
    pub ready: Slot<'d, KeyTag<254>>,
    pub stable: Rc<Cell<Option<bool>>>,
}

impl<'d> executor::raw::Layout<'d> for Clock<'d> {
    type Scope = marker::PhantomData<KeyTag<254>>;
    type ParkPlan = ();
}

/// SAFETY: the admitted ready route stays owned until this application is retired.
unsafe impl<'d> executor::raw::App<'d> for Clock<'d> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<254>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let driver = driver.context().driver_ref();
        let start = driver.clock().now();
        let tick = Instant::now();
        let advanced = (0..1_000).any(|_| {
            thread::yield_now();
            Instant::now() != tick
        });
        app.stable
            .set(Some(advanced && start == driver.clock().now()));
        ControlFlow::Break(())
    }
}

pub struct Storm<'d> {
    pub ready: Box<[Slot<'d, KeyTag<254>>]>,
    pub polls: Rc<Cell<Option<usize>>>,
    pub first: Rc<Cell<Option<usize>>>,
}

impl<'d> executor::raw::Layout<'d> for Storm<'d> {
    type Scope = marker::PhantomData<KeyTag<254>>;
    type ParkPlan = ();
}

/// SAFETY: all ready slots belong to this exact admitted route and pinned owner.
unsafe impl<'d> executor::raw::App<'d> for Storm<'d> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<254>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        app.polls
            .set(app.polls.get().and_then(|polls| polls.checked_add(1)));
        ControlFlow::Break(())
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        if app.first.get().is_none() {
            app.first.set(app.polls.get());
        }
    }
}

pub struct Deferred<'a> {
    pub calls: &'a mut Option<usize>,
    pub shutdown: Option<shutdown::Trigger>,
    pub fired: &'a mut Option<Result<(), shutdown::FireError>>,
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core)]
pub struct Missing<F, T> {
    #[pin]
    #[app]
    pub other_route: F,
    #[pin]
    #[app(optional)]
    pub app: Option<T>,
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core)]
pub struct Fallback<F, T> {
    #[pin]
    #[app]
    pub first: Missing<F, T>,
    #[pin]
    #[app]
    pub second: T,
}

impl<'d> executor::raw::Layout<'d> for Deferred<'_> {
    type Scope = marker::PhantomData<KeyTag<1>>;
    type ParkPlan = ();
}

/// SAFETY: this receiver returns the original event until its admitted owner consumes it.
unsafe impl<'d> executor::raw::App<'d> for Deferred<'_> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<1>>();

    fn dispatch<'event>(
        app: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let this = app.get_mut();
        *this.calls = this.calls.and_then(|calls| calls.checked_add(1));
        if *this.calls == Some(1) {
            ControlFlow::Break(event)
        } else {
            if let Some(trigger) = this.shutdown.take() {
                *this.fired = Some(trigger.fire());
            }
            ControlFlow::Continue(())
        }
    }
}

pub struct Saturate<'a, 'd> {
    pub ready: Slot<'d, KeyTag<254>>,
    pub activated: &'a Cell<Option<usize>>,
    pub parked: &'a Cell<Option<usize>>,
}

impl<'d> executor::raw::Layout<'d> for Saturate<'_, 'd> {
    type Scope = marker::PhantomData<KeyTag<254>>;
    type ParkPlan = ();
}

/// SAFETY: the retained ready slot and both turn admissions belong to this exact root.
unsafe impl<'d> executor::raw::App<'d> for Saturate<'_, 'd> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<254>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    unsafe fn activate<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        _: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        if app.parked.get().is_none() {
            if app.activated.get().is_none() {
                app.activated.set(Some(turn.app().remaining()));
            }
            while turn.app().permit().is_some() {}
            app.ready.activate();
        }
        ControlFlow::Break(())
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        if app.parked.get().is_none() {
            let work = turn.app();
            app.parked.set(work.permit().map(|_| work.remaining()));
        }
    }
}

pub struct Admitted;

impl<'d> root::Root<'d> for Admitted {
    type Output = bool;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<bool> {
        Poll::Ready(context.into_poll().1.try_continue().is_some())
    }
}
