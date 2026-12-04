use std::{cell::Cell, marker, ops::ControlFlow, pin, rc::Rc};

use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::{
    life::{self, finish},
    route::KeyTag,
    schedule, settings,
};
use dope_core::executor;

pub struct Stall {
    pub done: Rc<Cell<bool>>,
    pub gone: Rc<Cell<bool>>,
    pub out: Rc<Cell<bool>>,
}

impl<'d> executor::raw::Layout<'d> for Stall {
    type Scope = marker::PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

/// SAFETY: the installed owner observes its own finalization before output destruction.
unsafe impl<'d> executor::raw::App<'d> for Stall {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;

    fn progress<const STOP: bool>(
        _: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = state {
            waits.event(view.regions().0.proof());
        }
        ControlFlow::Continue(())
    }

    fn finish(
        app: pin::Pin<&mut Self>,
        _: life::Install<'_, 'd>,
        _: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        app.done.set(!app.out.get());
    }
}

impl Drop for Stall {
    fn drop(&mut self) {
        self.gone.set(self.done.get());
    }
}

pub struct Output(pub Rc<Cell<bool>>);

impl Drop for Output {
    fn drop(&mut self) {
        self.0.set(true);
    }
}
