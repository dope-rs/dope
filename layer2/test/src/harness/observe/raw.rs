use dope_core::io::event::Dispatch;
use std::{marker::PhantomData, ops::ControlFlow, pin::Pin};

use dope_core::driver::{
    life, route,
    route::{KeyTag, kind},
    schedule, settings,
};
use dope_core::{executor, io};

use crate::harness::observe::Trace;

impl<'d, const N: usize> executor::raw::Layout<'d> for &Trace<route::Erased<'d, kind::Any>, N> {
    type Scope = PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

// SAFETY: the borrowed trace has no pinned owners or operation authorities.
unsafe impl<'d, const N: usize> executor::raw::App<'d> for &Trace<route::Erased<'d, kind::Any>, N> {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const WAKE_ROUTES: settings::Routes = Self::ROUTES;
    fn dispatch<'event>(
        _: Pin<&mut Self>,
        _: Dispatch<'event, 'd, Self::Scope>,
        _: schedule::Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> ControlFlow<Dispatch<'event, 'd, Self::Scope>> {
        ControlFlow::Continue(())
    }

    /// # Safety
    /// The runtime supplies this exact pinned reference and route-zero event.
    unsafe fn activate<'app, 'driver, 'turn>(
        app: Pin<&'app mut Self>,
        target: route::Erased<'d, kind::Any>,
        _: schedule::Turn<'turn, 'd>,
        _: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) -> bool
    where
        'd: 'driver + 'turn,
    {
        app.get_mut().record(target);
        true
    }
}
