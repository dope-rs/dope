use dope_core::dope_sys::io::reactor::event::Report;
use std::{
    cell::Cell,
    convert::Infallible,
    ops::ControlFlow,
    pin::Pin,
    ptr::{self, NonNull},
};

use dope_core::driver::{
    life::{self, finish},
    schedule, settings,
};
use dope_core::{
    client::{Bound, Context, Provider},
    executor,
    topology::lending,
};

pub struct Owner<'a> {
    pub events: &'a Cell<u64>,
    pub address: &'a Cell<*const ()>,
}

impl Owner<'_> {
    fn at_residence(&self) {
        assert_eq!(self.address.get(), ptr::from_ref(self).cast());
    }
}

impl Drop for Owner<'_> {
    fn drop(&mut self) {
        if !self.address.get().is_null() {
            self.at_residence();
        }
        self.events.set((self.events.get() << 4) | 9);
    }
}

pub struct Backing<'a>(pub &'a Cell<u64>);

impl Drop for Backing<'_> {
    fn drop(&mut self) {
        assert_eq!(self.0.get() & 0xf, 9);
        self.0.set((self.0.get() << 4) | 0xa);
    }
}

// SAFETY: this fixture retains no native operation; its late cleanup is one cell transition.
unsafe impl<'d> lending::raw::Resume<'d> for Owner<'_> {}

pub struct Client<'app, 'd: 'app, 'a>(Bound<'app, 'd, Owner<'a>, NonNull<Cell<u64>>>);

impl Drop for Client<'_, '_, '_> {
    fn drop(&mut self) {
        // SAFETY: the exact provider retains this cell through client destruction.
        let state = unsafe { self.0.as_ref() };
        assert!(matches!(state.get(), 1 | 0x1234));
        state.set((state.get() << 4) | 5);
    }
}

impl<'d, 'a> Provider<'d> for Owner<'a> {
    type Client<'app>
        = Client<'app, 'd, 'a>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (owner, bound) = context.into_parts();
        owner.address.set(ptr::from_ref(owner.get_ref()).cast());
        owner.events.set(1);
        Client(bound.bind(NonNull::from(owner.events)))
    }
}

impl<'d> executor::raw::Layout<'d> for Owner<'_> {
    type Scope = Infallible;
    type ParkPlan = ();
}

unsafe impl<'d> executor::raw::App<'d> for Owner<'_> {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = 1;
    const PARK: bool = true;

    fn install(app: Pin<&mut Self>, _: life::Install<'_, 'd>) {
        app.at_residence();
        assert_eq!(app.events.get(), 1);
        app.events.set(0x12);
    }

    unsafe fn released(app: Pin<&mut Self>) {
        app.at_residence();
        assert_eq!(app.events.get(), 0x12345);
        app.events.set(0x123456);
    }

    fn progress<const STOP: bool>(
        app: Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if STOP && app.events.get() == 0x123456 {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        if app.events.get() == 0x123456 && turn.next_step(driver.context()).is_some() {
            app.events.set(0x1234567);
        }
    }

    fn shutdown(
        app: Pin<&mut Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        assert_eq!(app.events.get(), 0x123);
        app.events.set(0x1234);
    }

    fn finish(
        app: Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        _: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        app.at_residence();
        assert_eq!(app.events.get(), 0x1234567);
        app.events.set(0x12345678);
    }
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, driver = 'd)]
pub struct App<'app, 'd: 'app, 'a> {
    #[dispatcher(state)]
    pub client: Client<'app, 'd, 'a>,
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, driver = 'd)]
pub struct Clients<'app, 'd: 'app, 'a, 'b> {
    #[dispatcher(state)]
    pub first: Client<'app, 'd, 'a>,
    #[dispatcher(state)]
    pub second: Client<'app, 'd, 'b>,
}

pub struct Borrowed<'state, 'app, 'd: 'app, 'a>(pub Pin<&'state Client<'app, 'd, 'a>>);

impl<'d> executor::raw::Layout<'d> for Borrowed<'_, '_, 'd, '_> {
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: this application retains only its exact callback-local client borrow.
unsafe impl<'d> executor::raw::App<'d> for Borrowed<'_, '_, 'd, '_> {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = 0;
    const PARK: bool = false;

    fn install(app: Pin<&mut Self>, _: life::Install<'_, 'd>) {
        // SAFETY: this retained client keeps the exact provider cell alive.
        let state = unsafe { app.0.get_ref().0.as_ref() };
        assert_eq!(state.get(), 0x12);
        state.set(0x123);
    }
}
