use dope_test::harness::observe::VecCellExt as _;

pub mod server;
mod until;
use std::{
    cell::Cell,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    ops::ControlFlow,
    pin,
    time::Duration,
};

use dope::{
    core::{
        driver::{
            life,
            schedule::{Turn, Waits, clock},
            settings,
        },
        executor::{self, drive, raw, session},
        io,
        topology::lending,
    },
    manifold::{
        app::creation,
        service::discover::{Action, PollAt as _},
    },
};
use dope_dns::{
    TargetError, config,
    lookup::{Discovery, Metadata, create, error, refresh},
};
use o3::base::cell::region;
use pin_project::pin_project;
pub(crate) use until::Until;

use crate::common::fixture;

pub const DATAGRAM_ROUTE: u8 = 0;
pub const STREAM_ROUTE: u8 = 1;
pub const LANES: usize = 1;
pub const ADDRESSES: usize = 4;
pub const OUTBOUND: usize = 2;

pub struct Run {
    pub resolved: Cell<Vec<Vec<SocketAddr>>>,
    pub published: Cell<Vec<Metadata>>,
    pub failures: Cell<u32>,
    pub fault: Cell<Option<Advance>>,
    pub changes: Cell<u32>,
    pub allow_failures: bool,
    pub stop_after: usize,
}

impl Run {
    pub fn new(allow: bool, limit: usize) -> Self {
        Self {
            resolved: Cell::new(Vec::new()),
            published: Cell::new(Vec::new()),
            failures: Cell::new(0),
            fault: Cell::new(None),
            changes: Cell::new(0),
            allow_failures: allow,
            stop_after: limit,
        }
    }
}

pub fn try_configure(
    servers: config::Servers,
    max: u64,
    stale: u64,
    delay: Option<Duration>,
) -> Option<config::Config> {
    let mut config = fixture::configure(servers, 1);
    let timeout = match delay {
        Some(delay) => delay.checked_add(Duration::from_secs(1))?,
        None => Duration::from_millis(20),
    };
    config.query.attempt_timeout = timeout;
    config.query.total_timeout = timeout;
    config.refresh.minimum = Duration::from_millis(1);
    config.refresh.backoff.base = Duration::from_millis(1);
    config.refresh.backoff.max = Duration::from_millis(1);
    config.refresh.maximum_ttl = Duration::from_millis(max);
    config.refresh.before = Duration::from_millis(max);
    config.refresh.stale = Duration::from_millis(stale);
    Some(config)
}

#[pin_project]
pub(crate) struct Resolution<'observe, 'storage, 's, 'd, B> {
    pub(crate) discovery: Discovery<'storage, 's, 'd, refresh::Transport, LANES, ADDRESSES, B>,
    pub(crate) run: &'observe Run,
    pub(crate) next: &'observe Cell<Option<clock::Deadline<'d>>>,
}

impl<B> Resolution<'_, '_, '_, '_, B> {
    fn poll<'d>(
        query: &mut Discovery<'_, '_, 'd, refresh::Transport, LANES, ADDRESSES, B>,
        run: &Run,
        now: clock::Moment<'d>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> Option<clock::Deadline<'d>> {
        if run.resolved.len() == run.stop_after {
            return None;
        }
        let (value, poll_at) = match query.poll_at(token, now) {
            Action::Pending { poll_at } => return poll_at,
            Action::Stale { poll_at, .. } => {
                run.changes.set(run.changes.get() + 1);
                return poll_at;
            }
            Action::Published {
                snapshot,
                metadata,
                poll_at,
            } => {
                run.published.push(metadata);
                (
                    snapshot
                        .endpoints()
                        .iter()
                        .map(|endpoint| *endpoint.id())
                        .collect(),
                    poll_at,
                )
            }
            Action::Expired { poll_at, .. } => (Vec::new(), poll_at),
            Action::Failed { error, poll_at } => {
                if !run.allow_failures
                    || !matches!(
                        &error,
                        error::Error::Query {
                            kind: error::Kind::Timeout,
                            ..
                        }
                    )
                {
                    Advance::Query(error).record(&run.fault);
                }
                run.failures.set(run.failures.get() + 1);
                run.changes.set(run.changes.get() + 1);
                return poll_at;
            }
        };
        run.resolved.push(value);
        run.changes.set(run.changes.get() + 1);
        poll_at
    }
}

#[derive(Debug)]
pub enum Advance {
    Drive(drive::Error),
    Deadline,
    Clock(clock::Range),
    Signal(server::Failure),
    Query(error::Error<ADDRESSES>),
    Readiness,
}

impl Advance {
    pub(crate) fn record(self, fault: &Cell<Option<Self>>) {
        if let Some(first) = fault.replace(Some(self)) {
            fault.set(Some(first));
        }
    }
}

#[derive(Debug)]
pub enum Failure<'report> {
    Install(creation::Error),
    Target(TargetError),
    Lookup(create::Error),
    Advance(Advance),
    Session(session::Error<'report, Result<(), Advance>>),
}

impl<'report> From<lending::Error<'report, create::Error, Result<(), Advance>>>
    for Failure<'report>
{
    fn from(error: lending::Error<'report, create::Error, Result<(), Advance>>) -> Self {
        match error {
            lending::Error::Build(error) => Self::Lookup(error),
            lending::Error::Run(error) => Self::Session(error),
        }
    }
}

const fn v4(a: u8, b: u8, c: u8, d: u8) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(a, b, c, d)), 443)
}

pub const FIRST: [SocketAddr; 1] = [v4(10, 1, 105, 164)];
pub const NEXT: [SocketAddr; 2] = [v4(10, 1, 84, 243), v4(10, 1, 108, 45)];
pub const BOTH: [SocketAddr; 2] = [
    v4(10, 1, 105, 164),
    SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 443),
];

impl<'d, B> raw::Layout<'d> for Resolution<'_, '_, '_, 'd, B> {
    type Scope = std::convert::Infallible;
    type ParkPlan = ();
}

// SAFETY: this leaf holds the exact discovery through shutdown and native quiescence.
// It submits no native operation and receives no route; its provider retains those owners.
unsafe impl<'observe, 'app, 's: 'app, 'd: 'app, B> raw::App<'d>
    for Resolution<'observe, 'app, 's, 'd, B>
{
    const ROUTES: settings::Routes = settings::Routes::EMPTY;
    const PARK: bool = true;

    unsafe fn park<'a, 'driver, 'turn>(
        mut self: pin::Pin<&'a mut Self>,
        turn: Turn<'turn, 'd>,
        driver: &'driver mut life::Lifecycle<'d, impl io::Report>,
    ) where
        'd: 'driver + 'turn,
    {
        let this = self.as_mut().project();
        let now = turn.clock().now();
        let token = driver.context().state_token();
        if !this.discovery.is_ready(token)
            && this.next.get().is_none_or(|deadline| !deadline.is_due(now))
        {
            return;
        }
        let poll_at = Self::poll(this.discovery, this.run, now, token);
        if this.discovery.is_ready(token) {
            Advance::Readiness.record(&this.run.fault);
        }
        this.next.set(poll_at);
    }

    fn shutdown(
        mut self: pin::Pin<&mut Self>,
        _: Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl io::Report>,
    ) {
        self.as_mut().project().next.set(None);
    }

    fn progress<const STOP: bool>(
        self: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut Waits<'d>>,
    ) -> ControlFlow<()> {
        let this = self.project_ref();
        if this.discovery.is_ready(&view.regions().1) {
            return ControlFlow::Break(());
        }
        if let Some(waits) = state
            && let Some(deadline) = this.next.get()
        {
            waits.until(deadline);
        }
        ControlFlow::Continue(())
    }
}
