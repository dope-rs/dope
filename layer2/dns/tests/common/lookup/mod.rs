pub mod cases;
pub mod failure;
pub mod server;

use std::{net::SocketAddr, task::Poll, time::Duration};

use dope::manifold::service::discover::{self, PollAt as _, RefreshAt as _};
use dope_dns::{
    config,
    lookup::{self, error::Error, refresh::Transport},
};
use dope_fiber::{abi, context};
use dope_test::alloc::Tracker;
use failure::Run;

use crate::common::fixture;

pub fn configure(
    servers: config::Servers,
    tries: u8,
    attempt: Duration,
    total: Duration,
) -> config::Config {
    let mut config = fixture::configure(servers, tries);
    config.query.attempt_timeout = attempt;
    config.query.total_timeout = total;
    config
}

pub(crate) struct Resolve<'app, 's, 'd, B, const LANES: usize> {
    pub(crate) query: lookup::Discovery<'app, 's, 'd, Transport, LANES, 1, B>,
    pub(crate) start: bool,
}

impl<'app, 's, 'd, B: Unpin, const LANES: usize> abi::Fiber<'d>
    for Resolve<'app, 's, 'd, B, LANES>
{
    type Output = Result<Result<Option<SocketAddr>, Error<1>>, Run>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, mut cx) = call.into_parts();
        let this = this.get_mut();
        let now = cx.as_mut().driver().driver_ref().clock().now();
        let (action, count) = Tracker::count(|| {
            if !this.start {
                this.query.refresh_at(now, discover::Reason::Startup);
                this.start = true;
            }
            let action = this.query.poll_at(cx.as_mut().driver().state_token(), now);
            if matches!(action, discover::Action::Pending { .. })
                && !matches!(
                    this.query.poll_at(cx.as_mut().driver().state_token(), now),
                    discover::Action::Pending { .. }
                )
            {
                return Err(Run::Repeated);
            }
            Ok(action)
        });
        if count != 0 {
            return Poll::Ready(Err(Run::Allocated(count)));
        }
        let action = match action {
            Ok(action) => action,
            Err(error) => return Poll::Ready(Err(error)),
        };
        match action {
            discover::Action::Pending { .. }
            | discover::Action::Stale { .. }
            | discover::Action::Expired { .. } => {}
            discover::Action::Published { snapshot, .. } => {
                return Poll::Ready(Ok(Ok(snapshot.into_iter().next().map(|item| *item.id()))));
            }
            discover::Action::Failed { error, .. } => return Poll::Ready(Ok(Err(error))),
        }
        cx.wake();
        Poll::Pending
    }
}
