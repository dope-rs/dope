use engine::core::dope_sys::io::reactor::event::Report;
use engine::core::io::event::Dispatch;
use std::{
    cell::Cell,
    marker::{PhantomData, PhantomPinned},
    ops,
    pin::Pin,
    rc::Rc,
};

use engine::core::{
    driver::{
        life::{self, finish},
        route::{self, Identity, kind},
        schedule, settings,
    },
    executor,
};

#[derive(Default)]
pub struct Counts {
    pub activate: Rc<Cell<u32>>,
    pub tick: Rc<Cell<u32>>,
    pub install: Rc<Cell<u32>>,
    pub shutdown: Rc<Cell<u32>>,
    pub finish: Rc<Cell<u32>>,
}

pub struct Counter<ID: Identity, M = ()> {
    pub calls: Counts,
    pub marker: PhantomData<fn() -> (M, ID)>,
    pub _pinned: PhantomPinned,
}

impl<ID: Identity, M> Default for Counter<ID, M> {
    fn default() -> Self {
        Self {
            calls: Counts::default(),
            marker: PhantomData,
            _pinned: PhantomPinned,
        }
    }
}

impl<'d, ID: Identity, M> executor::raw::Layout<'d> for Counter<ID, M> {
    type Scope = PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: Counter retains no driver-visible pointer and remains pinned
// through the complete installed lifecycle.
unsafe impl<'d, ID: Identity, M> executor::raw::App<'d> for Counter<ID, M> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    const PARK: bool = true;

    fn install(app: Pin<&mut Self>, _: life::Install<'_, 'd>) {
        let calls = &app.as_ref().get_ref().calls.install;
        calls.set(calls.get() + 1);
    }

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let calls = &app.as_ref().get_ref().calls.tick;
        calls.set(calls.get() + 1);
    }

    fn shutdown(
        app: Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        let calls = &app.as_ref().get_ref().calls.shutdown;
        calls.set(calls.get() + 1);
    }

    fn finish(
        app: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        _: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        let calls = &app.as_ref().get_ref().calls.finish;
        calls.set(calls.get() + 1);
    }

    fn dispatch<'event>(
        _: Pin<&mut Self>,
        _: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ops::ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        ops::ControlFlow::Continue(())
    }

    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        _: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ops::ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        let calls = &app.as_ref().get_ref().calls.activate;
        calls.set(calls.get() + 1);
        ops::ControlFlow::Break(())
    }
}
