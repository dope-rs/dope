use dope::core::dope_sys::io::reactor::event::Report;
use dope::core::io::event::Dispatch;
use std::{marker::PhantomData, ops::ControlFlow, pin::Pin};

use dope::core::{
    driver::{
        life, schedule,
        settings::{self, Routes},
    },
    executor,
};
use dope_core::driver::route::KeyTag;

pub struct Empty;

impl<'d> executor::raw::Layout<'d> for Empty {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: this fixture has no fields or pinned owners and consumes no event authority.
unsafe impl<'d> executor::raw::App<'d> for Empty {
    const ROUTES: settings::Routes = Routes::singleton::<KeyTag<0>>();
    const COORDS: usize = 0;
    const PARK: bool = false;

    fn dispatch<'event>(
        _: Pin<&mut Self>,
        _: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        ControlFlow::Continue(())
    }
}
