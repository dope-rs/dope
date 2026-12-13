use std::task::Poll;

use dope_sys::io::reactor::event;
use o3::mem::{Lease, quota};

use crate::{
    Reported,
    driver::{life::Lifecycle, result::poll::Cause, schedule::Domain},
    ring::retire,
};

pub(crate) enum Lane {}

pub(in crate::driver) fn reclaim<'d, Report: event::Report<Event = Reported>>(
    ctx: &mut Lifecycle<'d, Report>,
    budget: &mut Lease<quota::Return<'_, Domain<'d, Lane>, usize>>,
) {
    let view = ctx.local.driver.descriptors().retirement();
    while let Some(take) = budget.take() {
        let Some(pending) = view.pending() else { break };
        take.commit();
        match retire::submit(ctx.local.backend, pending, view, ctx.report).map_err(Cause::from) {
            Ok(Poll::Ready(())) => {}
            Ok(Poll::Pending) => break,
            Err(cause) => {
                ctx.report.report(event::Reclaimed::Reactor(cause));
                break;
            }
        }
    }
}
