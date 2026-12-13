use std::{cell::Cell, convert::Infallible, ops::ControlFlow, pin, rc::Rc};

use dope_core::dope_sys::io::reactor::event::Report;
use dope_core::driver::{life::finish, route::KeyTag, schedule, settings};
use dope_core::executor;

pub struct Stall<'a> {
    pub done: &'a Cell<bool>,
    pub gone: &'a Cell<bool>,
    pub out: &'a Cell<bool>,
}

impl<'d> executor::Observer<'d> for Stall<'_> {
    type Scope = Infallible;
    const CLAIM: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();

    fn waiting<const STOP: bool>(
        _: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if let Some(waits) = state {
            waits.event(view.regions().0.proof());
        }
        ControlFlow::Continue(())
    }

    fn finished(
        app: pin::Pin<&mut Self>,
        _: &mut finish::Finish<'_, 'd, impl Report<Event = crate::common::Reported>>,
    ) {
        app.done.set(!app.out.get());
    }
}

impl Drop for Stall<'_> {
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
