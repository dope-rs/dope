use dope_sys::{
    io::reactor::event,
    table::{self, Slots as _, reclaim::Queue as _},
};
use o3::mem::quota;

use crate::{
    Reported,
    driver::{life::Lifecycle, schedule::Domain},
};

pub(crate) enum Lane {}

pub(in crate::driver) fn reclaim<'d, Report: event::Report<Event = Reported>>(
    ctx: &mut Lifecycle<'d, Report>,
    budget: &mut quota::Lease<'_, Domain<'d, Lane>>,
) {
    let view = ctx.local.driver.descriptors().retirement();
    while let Some(take) = budget.take() {
        let Some(pending) = view.pending() else { break };
        take.commit();
        if table::Retire::submit(&mut *ctx.local.backend, pending, view, &mut *ctx.report)
            .is_pending()
        {
            break;
        }
    }
}
