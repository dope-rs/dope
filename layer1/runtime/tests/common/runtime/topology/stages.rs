use dope_core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, convert::Infallible, ops::ControlFlow, pin::Pin, ptr};

use dope_core::driver::{
    life::{self, finish},
    schedule,
};
use dope_core::{
    client::{Bound, Context, Provider},
    executor::{self, session::Permit},
    io::fd::handles::Datagram,
    topology::lending,
};

pub struct Owner<'a, 'd> {
    pub events: &'a Cell<u64>,
    pub address: &'a Cell<*const ()>,
    pub socket: Option<Datagram<'d>>,
}

impl Owner<'_, '_> {
    fn at_residence(&self) {
        assert_eq!(self.address.get(), ptr::from_ref(self).cast());
    }
}

impl Drop for Owner<'_, '_> {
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

impl<'d> lending::Resume<'d> for Owner<'_, 'd> {}

pub struct Client<'app, 'd: 'app, 'a>(Bound<'app, 'd, Owner<'a, 'd>, &'a Cell<u64>>);

impl Drop for Client<'_, '_, '_> {
    fn drop(&mut self) {
        let state = *self.0;
        assert!(matches!(state.get(), 1 | 0x1234));
        state.set((state.get() << 4) | 5);
    }
}

impl<'d, 'a> Provider<'d> for Owner<'a, 'd> {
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
        Client(bound.bind(owner.events))
    }
}

impl<'d> executor::Observer<'d> for Owner<'_, 'd> {
    type Scope = Infallible;
    const COORDS: usize = 1;
    const PARK: bool = true;

    fn installed(app: executor::Stage<'_, 'd, Self, true>) {
        let app = app.inspect();
        app.at_residence();
        assert_eq!(app.events.get(), 1);
        app.events.set(0x12);
    }

    fn ended(app: executor::Stage<'_, 'd, Self, false>) {
        let app = app.inspect();
        app.at_residence();
        assert_eq!(app.events.get(), 0x12345);
        app.events.set(0x123456);
    }

    fn waiting<const STOP: bool>(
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

    fn parked<'i>(
        app: Pin<&Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        if app.events.get() == 0x123456 && turn.next_step(driver.context()).is_some() {
            app.events.set(0x1234567);
        }
    }

    fn stopping(
        app: Pin<&Self>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        assert_eq!(app.events.get(), 0x123);
        app.events.set(0x1234);
    }

    fn finished(
        app: Pin<&mut Self>,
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
    #[dispatcher(state)]
    pub socket: Datagram<'d>,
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

pub struct Borrowed<'state, 'app, 'd: 'app, 'a>(
    pub Pin<&'state Client<'app, 'd, 'a>>,
    pub Datagram<'d>,
);

impl<'d> executor::Observer<'d> for Borrowed<'_, '_, 'd, '_> {
    type Scope = Infallible;

    fn installed(app: executor::Stage<'_, 'd, Self, true>) {
        let app = app.inspect();
        let state = *app.0.get_ref().0;
        assert_eq!(state.get(), 0x12);
        state.set(0x123);
    }
}
