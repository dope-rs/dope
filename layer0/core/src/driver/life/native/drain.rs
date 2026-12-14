use std::task::Poll;

use dope_sys::io::reactor::event;
use o3::mem::quota;

use crate::{
    Reported,
    driver::{
        life::Lifecycle,
        result::poll::Cause,
        schedule::{Domain, state::Deferred},
    },
    ring::retire,
};

pub(in crate::driver) fn reclaim<'d, Report: event::Report<Event = Reported>>(
    ctx: &mut Lifecycle<'d, Report>,
    quota: &quota::Ledger<Domain<'d>>,
    limit: usize,
) -> Deferred {
    if limit == 0 {
        return Deferred::Unknown;
    }
    let view = ctx.local.driver.descriptors().retirement();
    let Some(mut pending) = view.pending() else {
        return Deferred::Empty;
    };
    let mut budget = quota.lease_up::<()>(limit);
    let Some(mut take) = budget.take() else {
        return Deferred::Unknown;
    };
    loop {
        take.commit();
        match retire::submit(ctx.local.backend, pending, view, ctx.report).map_err(Cause::from) {
            Ok(Poll::Ready(())) => {}
            Ok(Poll::Pending) => break,
            Err(cause) => {
                ctx.report.report(event::Reclaimed::Reactor(cause));
                break;
            }
        }
        let Some(credit) = budget.take() else { break };
        let Some(next) = view.pending() else { break };
        (take, pending) = (credit, next);
    }
    Deferred::Unknown
}
