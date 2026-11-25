use std::{
    cell::Cell,
    pin::Pin,
    ptr::{self, NonNull},
};

use dope_core::driver::{schedule, settings};
use dope_runtime::{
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
    type ParkPlan = ();
}

unsafe impl<'d> executor::raw::App<'d> for Owner<'_> {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = 1;
    const PARK: bool = true;

    fn install<'app, 'owner>(
        call: executor::raw::Install<'app, 'owner, 'd, Self>,
    ) -> executor::raw::Install<'app, 'owner, 'd, Self> {
        let (app, install) = call.into_parts();
        app.at_residence();
        assert_eq!(app.events.get(), 1);
        app.events.set(0x12);
        executor::raw::Install::new(app, install)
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
    ) -> std::ops::ControlFlow<()> {
        if STOP && app.events.get() == 0x123456 {
            std::ops::ControlFlow::Break(())
        } else {
            std::ops::ControlFlow::Continue(())
        }
    }
    fn select_park() -> Self::ParkPlan {}

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        _: &mut Self::ParkPlan,
        mut park: executor::raw::Park<'driver, 'turn, 'd>,
    ) where
        'd: 'driver + 'turn,
    {
        if app.events.get() == 0x123456 && park.next_step().is_some() {
            app.events.set(0x1234567);
        }
    }

    fn shutdown<'app, 'turn, 'driver>(
        call: executor::raw::Shutdown<'app, 'turn, 'driver, 'd, Self>,
    ) -> executor::raw::Shutdown<'app, 'turn, 'driver, 'd, Self> {
        let (app, turn, driver) = call.into_parts();
        assert_eq!(app.events.get(), 0x123);
        app.events.set(0x1234);
        executor::raw::Shutdown::new(app, turn, driver)
    }

    fn finish<'app, 'finish, 'owner, 'epoch>(
        call: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        let (app, install, finish) = call.into_parts();
        app.at_residence();
        assert_eq!(app.events.get(), 0x1234567);
        app.events.set(0x12345678);
        executor::raw::Finish::new(app, install, finish)
    }
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, manifold = ::dope_manifold, runtime = ::dope_runtime, driver = 'd)]
pub struct App<'app, 'd: 'app, 'a> {
    #[dispatcher(state)]
    pub client: Client<'app, 'd, 'a>,
}

#[pin_project::pin_project]
#[derive(dope_gen::Application)]
#[dispatcher(core = ::dope_core, manifold = ::dope_manifold, runtime = ::dope_runtime, driver = 'd)]
pub struct Clients<'app, 'd: 'app, 'a, 'b> {
    #[dispatcher(state)]
    pub first: Client<'app, 'd, 'a>,
    #[dispatcher(state)]
    pub second: Client<'app, 'd, 'b>,
}

pub struct Borrowed<'state, 'app, 'd: 'app, 'a>(pub Pin<&'state Client<'app, 'd, 'a>>);

impl<'d> executor::raw::Layout<'d> for Borrowed<'_, '_, 'd, '_> {
    type ParkPlan = ();
}

// SAFETY: this application retains only its exact callback-local client borrow.
unsafe impl<'d> executor::raw::App<'d> for Borrowed<'_, '_, 'd, '_> {
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = 0;
    const PARK: bool = false;

    fn select_park() -> Self::ParkPlan {}

    unsafe fn park<'app, 'driver, 'turn>(
        _: Pin<&'app mut Self>,
        _: &mut Self::ParkPlan,
        _: executor::raw::Park<'driver, 'turn, 'd>,
    ) where
        'd: 'driver + 'turn,
    {
    }

    fn install<'app, 'owner>(
        call: executor::raw::Install<'app, 'owner, 'd, Self>,
    ) -> executor::raw::Install<'app, 'owner, 'd, Self> {
        let (app, install) = call.into_parts();
        // SAFETY: this retained client keeps the exact provider cell alive.
        let state = unsafe { app.0.get_ref().0.as_ref() };
        assert_eq!(state.get(), 0x12);
        state.set(0x123);
        executor::raw::Install::new(app, install)
    }
}
