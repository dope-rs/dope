use engine::core::dope_sys::io::reactor::event::Report;
use std::{cell::Cell, convert::Infallible, marker::PhantomPinned, pin::Pin, rc::Rc};

use engine::core::{
    driver::{life, route::KeyTag, schedule, settings},
    executor,
};

use crate::common::macros::fairness::Child;

pub struct Count {
    active: Rc<Cell<bool>>,
    count: Rc<Cell<usize>>,
    _pinned: PhantomPinned,
}

impl Count {
    pub fn new(active: &Rc<Cell<bool>>, count: &Rc<Cell<usize>>) -> Self {
        Self {
            active: Rc::clone(active),
            count: Rc::clone(count),
            _pinned: PhantomPinned,
        }
    }
}

impl<'d> executor::raw::Layout<'d> for Count {
    type Scope = Infallible;
    type ParkPlan = ();
}

// SAFETY: Count retains no driver-visible pointer and remains pinned in Mixed.
unsafe impl<'d> executor::raw::App<'d> for Count {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;
    const COORDS: usize = 1;
    const PARK: bool = true;

    unsafe fn park<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        turn: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) where
        'd: 'driver + 'turn,
    {
        let this = app.as_ref().get_ref();
        if this.active.get() {
            let mut work = turn.coord();
            while work.take().is_ok() {
                this.count.set(this.count.get() + 1);
            }
        }
    }
}

#[pin_project::pin_project]
#[derive(engine::Application)]
#[dispatcher(crate = ::engine)]
pub struct Mixed {
    #[pin]
    #[app]
    pub first: Count,
    #[pin]
    #[app]
    pub child: Child,
}
