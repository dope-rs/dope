//! Statically dispatched runtime probes for integration tests.

use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::io::event::Dispatch;
use std::{marker, ops, pin};

use dope_core::driver::{
    self,
    life::{self, finish},
    route,
    route::Identity,
    schedule,
    schedule::{clock, ready},
    settings,
};
use dope_core::executor;
use o3::base::cell::region;
use route::kind;

/// Direct lifecycle behavior and the retained park mode of one runtime probe.
pub trait Hooks<'d, R>: Unpin {
    type Park;

    const WAKE: bool = false;

    fn dispatch<'event, S: route::Selection>(
        &mut self,
        _: &mut R,
        _: Dispatch<'event, 'd, S>,
    ) -> ops::ControlFlow<Dispatch<'event, 'd, S>> {
        ops::ControlFlow::Continue(())
    }

    fn activate(
        &mut self,
        _: &mut R,
        _: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) {
    }

    fn progress(
        &self,
        _: &R,
        _: &region::Token<region::Identity<'d>>,
        _: clock::Clock<'_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ops::ControlFlow<()> {
        ops::ControlFlow::Continue(())
    }

    fn shutdown(&mut self, _: &mut R) {}

    fn finish(&mut self, _: &mut R) {}
}

pub trait Park<'d, R>: Hooks<'d, R> {
    fn pre_park(&mut self, ready: &mut R, turn: schedule::Turn<'_, 'd>);
}

pub struct On;
pub struct Off;

pub struct Builder<H> {
    hooks: H,
}

impl<H> Builder<H> {
    pub const fn new(hooks: H) -> Self {
        Self { hooks }
    }

    pub fn probe<'d, ID: Identity>(self) -> Probe<'d, (), H, ID>
    where
        H: Hooks<'d, ()>,
    {
        Probe::<'_, (), H, ID> {
            ready: (),
            hooks: self.hooks,
            driver: marker::PhantomData,
        }
    }

    pub fn ready<'d, ID: Identity>(
        self,
        ready: ready::Slot<'d, ID>,
    ) -> Probe<'d, ready::Slot<'d, ID>, H, ID>
    where
        H: Hooks<'d, ready::Slot<'d, ID>>,
    {
        Probe::<'_, ready::Slot<'d, ID>, H, ID> {
            ready,
            hooks: self.hooks,
            driver: marker::PhantomData,
        }
    }

    pub fn ready_set<'d, ID: Identity>(
        self,
        ready: Box<[ready::Slot<'d, ID>]>,
    ) -> Probe<'d, Box<[ready::Slot<'d, ID>]>, H, ID>
    where
        H: Hooks<'d, Box<[ready::Slot<'d, ID>]>>,
    {
        Probe::<'_, Box<[ready::Slot<'d, ID>]>, H, ID> {
            ready,
            hooks: self.hooks,
            driver: marker::PhantomData,
        }
    }
}

/// One statically routed dispatcher probe with no dynamic dispatch or allocation.
pub struct Probe<'d, R, H, ID> {
    ready: R,
    hooks: H,
    driver: marker::PhantomData<fn(&'d (), ID) -> &'d ()>,
}

trait ParkCall<'d, R> {
    const PARK: bool;

    /// # Safety
    /// The root, prepared plan, and park authority belong to the same installation.
    unsafe fn call<'app, 'turn>(app: pin::Pin<&'app mut R>, turn: schedule::Turn<'turn, 'd>)
    where
        'd: 'turn;
}

impl<'d, R> ParkCall<'d, R> for Off {
    const PARK: bool = false;

    unsafe fn call<'app, 'turn>(_: pin::Pin<&'app mut R>, _: schedule::Turn<'turn, 'd>)
    where
        'd: 'turn,
    {
    }
}

impl<'d, R, H, ID: Identity> ParkCall<'d, Probe<'d, R, H, ID>> for On
where
    R: Ready<'d>,
    H: Park<'d, R>,
{
    const PARK: bool = true;

    /// # Safety
    /// The pinned probe, prepared unit plan, and park authority must belong to
    /// the same installed root; its hooks retain no authority beyond this call.
    unsafe fn call<'app, 'turn>(
        mut app: pin::Pin<&'app mut Probe<'d, R, H, ID>>,
        turn: schedule::Turn<'turn, 'd>,
    ) where
        'd: 'turn,
    {
        let this = app.as_mut().get_mut();
        this.hooks.pre_park(&mut this.ready, turn);
    }
}

trait Ready<'d>: Unpin {}

impl<'d> Ready<'d> for () {}
impl<'d, Tag: route::Tag> Ready<'d> for ready::Slot<'d, Tag> {}
impl<'d, Tag: route::Tag> Ready<'d> for Box<[ready::Slot<'d, Tag>]> {}

impl<'d, R, H, ID: Identity> executor::raw::Layout<'d> for Probe<'d, R, H, ID>
where
    H: Hooks<'d, R>,
{
    type Scope = marker::PhantomData<ID>;
    type ParkPlan = ();
}

// SAFETY: the probe retains its exact ready owners and direct lifecycle calls.
unsafe impl<'d, R, H, ID: Identity> executor::raw::App<'d> for Probe<'d, R, H, ID>
where
    R: Ready<'d>,
    H: Hooks<'d, R>,
    H::Park: ParkCall<'d, Self>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const WAKE_ROUTES: settings::Routes = if H::WAKE {
        Self::ROUTES
    } else {
        settings::Routes::EMPTY
    };
    const COORDS: usize = 0;
    const PARK: bool = H::Park::PARK;

    unsafe fn park<'app, 'driver, 'turn>(
        app: pin::Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        // SAFETY: the exact installed probe, selected plan, and authority are unchanged.
        unsafe { H::Park::call(app, turn) }
    }

    // SAFETY: the route check retains this exact installed pinned probe.
    unsafe fn activate<'app, 'driver, 'turn>(
        mut app: pin::Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ops::ControlFlow<()>
    where
        'd: 'driver + 'turn,
    {
        if !Self::WAKE_ROUTES.has_route(target.route()) {
            return ops::ControlFlow::Continue(());
        }
        let this = app.as_mut().get_mut();
        this.hooks
            .activate(&mut this.ready, target, turn, driver.context());
        ops::ControlFlow::Break(())
    }

    fn dispatch<'event>(
        app: pin::Pin<&mut Self>,
        event: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ops::ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        let this = app.get_mut();
        this.hooks.dispatch(&mut this.ready, event)
    }

    fn progress<const STOP: bool>(
        app: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        waits: Option<&mut schedule::Waits<'d>>,
    ) -> ops::ControlFlow<()> {
        let this = app.get_ref();
        this.hooks
            .progress(&this.ready, &view.regions().0, view.clock(), waits)
    }

    fn shutdown(
        mut app: pin::Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        let this = app.as_mut().get_mut();
        this.hooks.shutdown(&mut this.ready);
    }

    fn finish(
        mut app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        _: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        let this = app.as_mut().get_mut();
        this.hooks.finish(&mut this.ready);
    }
}
