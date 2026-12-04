use std::{cell::Cell, marker, ops::ControlFlow, pin};

use dope_core::driver::{route::KeyTag, schedule, settings};
use dope_core::executor;

#[derive(Default)]
pub struct Quiesce {
    seen: Cell<bool>,
}

impl<'d> executor::raw::Layout<'d> for Quiesce {
    type Scope = marker::PhantomData<KeyTag<0>>;
    type ParkPlan = ();
}

/// SAFETY: this owner retains no driver resource and only observes its traversal.
unsafe impl<'d> executor::raw::App<'d> for Quiesce {
    const ROUTES: settings::Routes = settings::Routes::singleton::<KeyTag<0>>();
    const DISPATCH_ROUTES: settings::Routes = settings::Routes::EMPTY;

    fn progress<const STOP: bool>(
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
