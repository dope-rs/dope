use std::{
    cell::Cell,
    convert::Infallible,
    marker::{PhantomData, PhantomPinned},
    pin::Pin,
    rc::Rc,
};

use engine::core::{
    driver::{self, route::Identity, schedule, settings},
    executor, io,
};

pub struct Budget<ID: Identity> {
    pub first: Rc<Cell<Option<(usize, usize)>>>,
    pub marker: PhantomData<fn() -> ID>,
    pub _pinned: PhantomPinned,
}

impl<'d, ID: Identity> executor::raw::Layout<'d> for Budget<ID> {
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: Budget retains no driver-visible pointer and remains pinned
// within Metered for the complete run.
unsafe impl<'d, ID: Identity> executor::raw::App<'d> for Budget<ID> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<ID>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        _: &'driver mut driver::life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let this = app.as_ref().get_ref();
        if this.first.get().is_some() {
            return;
        }
        let mut maint = 0;
        while turn.maint().permit().is_some() {
            maint += 1;
        }
        let mut app = 0;
        while turn.app().permit().is_some() {
            app += 1;
        }
        this.first.set(Some((maint, app)));
    }
}
