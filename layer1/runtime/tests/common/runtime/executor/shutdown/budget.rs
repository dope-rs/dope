use std::{cell::Cell, convert::Infallible, ops::ControlFlow, pin};

use dope_core::driver::{route::KeyTag, schedule, settings};
use dope_core::executor;

#[derive(Default)]
pub struct Quiesce {
    seen: Cell<bool>,
}

impl<'d> executor::Observer<'d> for Quiesce {
    type Scope = Infallible;
    const CLAIM: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();

    fn waiting<const STOP: bool>(
        app: pin::Pin<&Self>,
        _: executor::raw::Progress<'_, '_, 'd>,
        _: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        if app.seen.replace(true) {
            ControlFlow::Continue(())
        } else {
            ControlFlow::Break(())
        }
    }
}
