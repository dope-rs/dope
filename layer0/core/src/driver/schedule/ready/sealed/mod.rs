use dope_sys::io::reactor::event;

use crate::{
    driver::{
        life,
        route::{self, kind::Any},
        schedule,
    },
    executor::{self, drive::turn::modes},
    topology::lending,
};

mod set;
pub(super) use set::Set;

pub(super) fn deliver<'app, 'd: 'app, D: executor::raw::App<'d>>(
    mode: &mut modes::App<'_, 'app, 'd, D, impl lending::Project<D>>,
    target: route::Erased<'d, Any>,
    work: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl event::Report<Event = crate::Reported>>,
) {
    if D::WAKE_ROUTES.has_route(target.route()) {
        // SAFETY: the target was admitted for this installed root on its owning turn.
        let _ = unsafe {
            D::activate(
                lending::Project::<D>::exclusive(mode.token.pin_mut(mode.stored).project().app),
                target,
                work,
                driver,
                mode.permit,
            )
        };
    }
}
