use crate::conn::id;
use crate::runtime::embedded::{Drives, link::Link};
use crate::runtime::{
    embedded,
    mux::{handler, manage},
};
use crate::stream;
use dope::core::{
    driver::{self, route, schedule, settings},
    executor,
    io::Report,
};
use std::{convert::Infallible, ops::ControlFlow, pin};

impl<'d, const ID: u8, H, B, S> executor::raw::Layout<'d> for embedded::Endpoint<'d, ID, H, B, S>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
{
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: the endpoint and every identity remain pinned and branded through finish.
unsafe impl<'d, const ID: u8, H, B, S> executor::raw::App<'d>
    for embedded::Endpoint<'d, ID, H, B, S>
where
    H: handler::Handler<'d, ID, B, id::Driver<'d>>,
    B: stream::Recv,
    S: Drives<'d, ID, H, B>,
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<ID>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        mut owner: pin::Pin<&'a mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        driver: &'driver mut driver::life::Lifecycle<'d, impl Report>,
    ) where
        'd: 'driver + 'turn,
    {
        if *owner.as_ref().project_ref().stopping {
            owner
                .as_mut()
                .shutdown_at(turn.app(), driver.driver_ref().clock().now());
        } else {
            S::drive(owner, turn.app(), driver.context());
        }
    }

    fn install(owner: pin::Pin<&mut Self>, _: driver::life::Install<'_, 'd>) {
        owner.project().mux.opened();
    }

    fn shutdown(
        owner: pin::Pin<&mut Self>,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut driver::life::Lifecycle<'d, impl Report>,
    ) {
        owner.shutdown_at(turn.app(), driver.driver_ref().clock().now());
    }

    fn progress<const STOP: bool>(
        owner: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        owner.progress(view.clock(), state)
    }

    fn finish(
        mut owner: pin::Pin<&mut Self>,
        _: driver::life::Install<'_, 'd>,
        proof: &mut driver::life::finish::Finish<'_, 'd, impl Report>,
    ) {
        manage::Shutdown::new(owner.as_mut().project().mux).finish(proof);
        owner.project().mux.finalized(None);
    }
}

impl<'d, const ROUTE: u8, const FROM: u8, const TO: u8> executor::raw::Layout<'d>
    for Link<'d, ROUTE, FROM, TO>
{
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: the enclosing generation retains and reclaims every issued arena owner.
unsafe impl<'d, const ROUTE: u8, const FROM: u8, const TO: u8> executor::raw::App<'d>
    for Link<'d, ROUTE, FROM, TO>
{
    const ROUTES: settings::Routes = settings::Routes::singleton::<route::KeyTag<ROUTE>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        owner: pin::Pin<&'a mut Self>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut driver::life::Lifecycle<'d, impl Report>,
    ) where
        'd: 'driver + 'turn,
    {
        owner.as_ref().get_ref().wake();
    }
}
