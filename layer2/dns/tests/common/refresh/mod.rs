use dope::core::dope_sys::io::reactor::event::Report;
use dope_test::harness::observe::VecCellExt as _;

pub mod server;
use std::{
    cell::{Cell, OnceCell},
    convert::Infallible,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    ops::ControlFlow,
    pin,
    task::Poll,
};

use dope::{
    core::{
        driver::{
            life,
            schedule::{Turn, Waits, clock},
        },
        executor::{self, drive, root, session::Permit},
    },
    manifold::{
        app::creation,
        service::discover::{Action, PollAt as _},
    },
};
use dope_dns::{
    TargetError,
    lookup::{Discovery, Metadata, error, refresh},
};
use o3::base::cell::region;

pub const LANES: usize = 1;
pub const ADDRESSES: usize = 4;
pub const OUTBOUND: usize = 2;

pub struct Run {
    pub resolved: Cell<Vec<Vec<SocketAddr>>>,
    pub published: Cell<Vec<Metadata>>,
    pub failures: Cell<u32>,
    pub fault: OnceCell<Fault>,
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
            fault: OnceCell::new(),
            changes: Cell::new(0),
            allow_failures: allow,
            stop_after: limit,
        }
    }

    pub fn until<'a, 'peer>(
        &'a self,
        server: &'a mut server::Server<'peer>,
    ) -> impl for<'d> root::Root<'d, Output = Result<Option<(Vec<u8>, SocketAddr)>, server::Failure>>
    {
        Until {
            changes: &self.changes,
            before: self.changes.get(),
            server,
            lost: 0,
        }
    }
}

struct Until<'a, 'peer> {
    changes: &'a Cell<u32>,
    before: u32,
    server: &'a mut server::Server<'peer>,
    lost: u8,
}

impl<'d> root::Root<'d> for Until<'_, '_> {
    type Output = Result<Option<(Vec<u8>, SocketAddr)>, server::Failure>;

    fn poll(context: root::Context<'_, 'd, Self>) -> Poll<Self::Output> {
        let (this, wake, _, _) = context.into_parts();
        let this = this.get_mut();
        match this.server.poll(&mut this.lost) {
            Ok(Some(reply)) => return Poll::Ready(Ok(Some(reply))),
            Ok(None) => {}
            Err(error) => return Poll::Ready(Err(error)),
        }
        if this.changes.get() != this.before || this.lost == 3 {
            Poll::Ready(Ok(None))
        } else {
            wake.wake();
            Poll::Pending
        }
    }
}

type Query<'a, 's, 'd, B> = Discovery<'a, 's, 'd, refresh::Transport, LANES, ADDRESSES, B>;

pub struct Resolution<'observe, 'storage, 's, 'd, B> {
    pub discovery: region::Value<region::Identity<'d>, Query<'storage, 's, 'd, B>>,
    pub run: &'observe Run,
    pub next: &'observe Cell<Option<clock::Deadline<'d>>>,
}

impl<B> Resolution<'_, '_, '_, '_, B> {
    fn poll<'d>(
        query: &mut Query<'_, '_, 'd, B>,
        run: &Run,
        now: clock::Moment<'d>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> Option<clock::Deadline<'d>> {
        if run.resolved.len() == run.stop_after {
            return None;
        }
        let (value, poll_at) = match query.poll_at(token, now, &mut None) {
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
                    let _ = run.fault.set(Fault::Query(error));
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
pub enum Fault {
    Query(error::Error<error::Completion<ADDRESSES>>),
    Readiness,
}

#[derive(Debug)]
pub enum Advance<'a> {
    Drive(drive::Error),
    Deadline,
    Clock(clock::Range),
    Signal(server::Failure),
    Observed(&'a Fault),
}

#[derive(Debug)]
pub enum Setup {
    Install(creation::Error),
    Target(TargetError),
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

impl<'d, B: Unpin> executor::Observer<'d> for Resolution<'_, '_, '_, 'd, B> {
    type Scope = Infallible;
    const PARK: bool = true;

    fn parked<'i>(
        this: pin::Pin<&Self>,
        turn: Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
        _: Permit<'i, 'd>,
    ) where
        Self: 'i,
    {
        let now = turn.clock().now();
        let (owner, token) = driver.context().regions_mut();
        let query = owner.borrow_mut(&this.discovery);
        if !query.is_ready(token) && this.next.get().is_none_or(|deadline| !deadline.is_due(now)) {
            return;
        }
        let poll_at = Self::poll(query, this.run, now, token);
        if query.is_ready(token) {
            let _ = this.run.fault.set(Fault::Readiness);
        }
        this.next.set(poll_at);
    }

    fn stopping(
        this: pin::Pin<&Self>,
        _: Turn<'_, 'd>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::common::Reported>>,
    ) {
        this.next.set(None);
    }

    fn waiting<const STOP: bool>(
        this: pin::Pin<&Self>,
        view: executor::raw::Progress<'_, '_, 'd>,
        state: Option<&mut Waits<'d>>,
    ) -> ControlFlow<()> {
        let (owner, token) = view.regions();
        if owner.borrow(&this.discovery).is_ready(token) {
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
