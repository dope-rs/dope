use dope_core::dope_sys::io::reactor::event::{Report, kind};
use std::pin;

use crate::network::conn::pool;
use dope_core::{
    Backend,
    dope_sys::io::socket::accept::Source,
    driver::{
        life::{self, finish},
        retained::flight,
        route::{self, Identity, indices, table},
        schedule::{self, clock},
    },
    io::{fd::handles, socket::option},
};
use dope_runtime::random;
use o3::{alloc, base::time::Positive};
type Route<ID> = <ID as route::Materialize<kind::Accept>>::With;
type Binding<'n, 'd, ID> = (Accept<'n, 'd, ID, ()>, flight::Need<Route<ID>>);

use sealed::peers::{Full, Peers};
use table::conn::Capacity;

use crate::{
    app::{creation, env::quota::PerIp},
    network::listener::{AcceptError, Watch, handler::Application},
};

pub(in crate::network::listener) mod mode;
pub(in crate::network::listener) mod open;
pub(in crate::network::listener) mod sealed;

#[repr(transparent)]
pub(in crate::network::listener) struct Admission<'d, ID: Identity>(pool::Physical<'d, ID>);

enum Rejection<E> {
    Unavailable,
    IdentityExhausted,
    Peer(Full),
    Application(E),
}

const MAX_ONESHOT_LANES: usize = {
    let native = <Backend as Source>::MAX_IN_FLIGHT.get();
    if native < schedule::LIMIT {
        native
    } else {
        schedule::LIMIT
    }
};
const RETRY_DELAY: Positive = Positive::from_millis::<10>();
const _: () = assert!(MAX_ONESHOT_LANES <= u16::MAX as usize);
#[pin_project::pin_project(!Unpin)]
pub(in crate::network::listener) struct Accept<
    'n,
    'd,
    ID: Identity,
    F = flight::raw::Slots<'d, Route<ID>>,
> {
    #[pin]
    pub(in crate::network::listener) fd: Option<handles::Descriptor<'d>>,
    pub(in crate::network::listener) flights: F,
    pub(in crate::network::listener) mode: mode::Mode<'d, ID>,
    capacity: Capacity,
    options: option::Set,
    quota: Option<Peers<'d, ID>>,
    pub(in crate::network::listener) watch: &'n Watch<'d>,
    pub(in crate::network::listener) retry: Option<clock::Deadline<'d>>,
}

pub(in crate::network::listener) struct Prepared<'d, ID: Identity> {
    capacity: Capacity,
    quota: Option<Peers<'d, ID>>,
}

impl<'d, ID: Identity> Prepared<'d, ID> {
    pub(in crate::network::listener) fn try_new(
        capacity: Capacity,
        policy: PerIp,
        hash: random::HashState<'d>,
    ) -> Result<Self, creation::Error> {
        Ok(Self {
            capacity,
            quota: match policy.limit() {
                Some(limit) => Some(Peers::try_new(capacity.into(), limit, hash)?),
                None => None,
            },
        })
    }

    pub(in crate::network::listener) fn bind<'n, 'w, A>(
        self,
        fd: handles::Descriptor<'d>,
        opts: option::Set,
        watch: &'n Watch<'d>,
    ) -> Result<Binding<'n, 'd, ID>, alloc::Error>
    where
        'd: 'w,
        A: Application<'w, 'd, ID>,
    {
        let Prepared { capacity, quota } = self;
        let total = table::Capacity::from(capacity);
        let edge = indices::Edge::from(capacity);
        let routes = fd.driver().targets::<Route<ID>>();
        let (flights, mode) = if A::PEER_ADDRESS || quota.is_some() {
            let cap = total.count().get().min(MAX_ONESHOT_LANES) as u16;
            let flights = flight::Need::new(flight::Capacity::capped::<MAX_ONESHOT_LANES>(total));
            (flights, mode::Mode::try_oneshot(routes, edge, cap)?)
        } else {
            (
                flight::Need::new(flight::Capacity::fixed::<1>()),
                mode::Mode::multishot(routes, edge),
            )
        };
        Ok((
            Accept {
                fd: Some(fd),
                flights: (),
                mode,
                capacity,
                options: opts,
                quota,
                watch,
                retry: None,
            },
            flights,
        ))
    }
}

impl<'n, 'd, ID: Identity> Accept<'n, 'd, ID, ()> {
    pub(in crate::network::listener) fn commit(
        self,
        flights: flight::raw::Slots<'d, Route<ID>>,
    ) -> Accept<'n, 'd, ID> {
        let Self {
            fd,
            flights: (),
            mode,
            capacity,
            options,
            quota,
            watch,
            retry,
        } = self;
        Accept {
            fd,
            flights,
            mode,
            capacity,
            options,
            quota,
            watch,
            retry,
        }
    }
}

impl<'d, ID: Identity> Accept<'_, 'd, ID> {
    pub(in crate::network::listener) fn failed(self: pin::Pin<&mut Self>, error: AcceptError) {
        self.project().watch.record(error);
    }

    pub(in crate::network::listener) const fn options(&self) -> option::Set {
        self.options
    }

    pub(in crate::network::listener) fn stop_accept(
        mut self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.as_mut().project();
        *this.retry = None;
        this.mode.stop(driver);
        self.retire();
    }

    pub(in crate::network::listener) fn retire(self: pin::Pin<&mut Self>) {
        if self.mode.is_stopped() && self.mode.in_flight() == 0 {
            drop(self.project().fd.get_mut().take());
        }
    }

    fn defer(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if self.mode.is_stopped() {
            return;
        }
        *self.as_mut().project().retry = Some(now.clamp_add(RETRY_DELAY));
        self.pause(driver);
    }

    pub(in crate::network::listener) fn pause(
        self: pin::Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if let mode::Mode::Multishot { arm, .. } = self.project().mode {
            arm.stop(driver);
        }
    }

    pub(in crate::network::listener) fn is_active(&self) -> bool {
        self.mode.in_flight() != 0
    }

    pub(in crate::network::listener) fn finish(
        self: pin::Pin<&mut Self>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        *this.retry = None;
        this.mode.finish(proof);
    }

    pub(in crate::network::listener) fn release(
        self: pin::Pin<&mut Self>,
        admit: Admission<'d, ID>,
    ) {
        if let Some(peers) = self.project().quota {
            peers.release(admit);
        }
    }
}
