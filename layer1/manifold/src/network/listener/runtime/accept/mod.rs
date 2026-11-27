use std::{net, pin};

use dope_core::{
    Backend,
    dope_sys::io::socket::accept::Source,
    driver::{
        self,
        life::finish,
        retained::flight,
        route::{self, Identity, indices, kind, table},
        schedule::{self, clock},
    },
    io::{
        fd::handles,
        socket::option,
    },
};
use crate::network::connection::pool;
use dope_runtime::random;
use o3::{alloc, base::time::Positive};
type Route<ID> = <ID as route::Materialize<kind::Accept>>::With;
type Binding<'n, 'd, ID> = (Accept<'n, 'd, ID, ()>, flight::Need<Route<ID>>);

pub(in crate::network::listener) use peers::Admission;
use peers::Quota;
use table::conn::Capacity;

use crate::{
    app::{creation, env::quota::PerIp},
    network::listener::AcceptError,
};

pub(in crate::network::listener) mod mode;
mod peers;
pub(in crate::network::listener) mod phase;

enum Rejection<E> {
    Unavailable,
    IdentityExhausted,
    Peer(peers::Full),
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
// Bound persistent exhaustion to 100 retry batches per second without a timer slot.
const RETRY_DELAY: Positive = Positive::from_millis::<10>();
const _: () = assert!(MAX_ONESHOT_LANES <= u16::MAX as usize);
#[pin_project::pin_project(!Unpin)]
pub(in crate::network::listener) struct Accept<
    'n,
    'd,
    ID: Identity,
    F = flight::Slots<'d, Route<ID>>,
> {
    #[pin]
    pub(in crate::network::listener) fd: Option<handles::Descriptor<'d>>,
    pub(in crate::network::listener) flights: F,
    pub(in crate::network::listener) mode: mode::Mode<'d, ID>,
    capacity: Capacity,
    options: option::Set,
    quota: Quota<'d, ID>,
    pub(in crate::network::listener) watch: &'n crate::network::listener::Watch<'d>,
    pub(in crate::network::listener) retry: Option<clock::Deadline<'d>>,
}

pub(in crate::network::listener) struct Prepared<'d, ID: Identity> {
    capacity: Capacity,
    quota: Quota<'d, ID>,
}

impl<'d, ID: Identity> Prepared<'d, ID> {
    pub(in crate::network::listener) fn try_new(
        capacity: Capacity,
        policy: PerIp,
        hash: random::HashState<'d>,
    ) -> Result<Self, creation::Error> {
        Ok(Self {
            capacity,
            quota: Quota::try_new(capacity.into(), policy, hash)?,
        })
    }

    pub(in crate::network::listener) fn bind<'n>(
        self,
        fd: handles::Descriptor<'d>,
        opts: option::Set,
        watch: &'n crate::network::listener::Watch<'d>,
    ) -> Result<Binding<'n, 'd, ID>, alloc::Error> {
        let Prepared { capacity, quota } = self;
        let total = table::Capacity::from(capacity);
        let edge = indices::Edge::from(capacity);
        let routes = fd.driver().targets::<Route<ID>>();
        let (flights, mode) = if quota.is_limited() {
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
        flights: flight::Slots<'d, Route<ID>>,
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

impl<'n, 'd, ID: Identity> Accept<'n, 'd, ID> {
    pub(in crate::network::listener) fn failed(self: pin::Pin<&mut Self>, error: AcceptError) {
        self.project().watch.record(error);
    }

    pub(in crate::network::listener) const fn options(&self) -> option::Set {
        self.options
    }

    pub(in crate::network::listener) fn stop_accept(
        mut self: pin::Pin<&mut Self>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) {
        let this = self.as_mut().project();
        *this.retry = None;
        this.mode.stop(driver);
        self.retire();
    }

    pub(in crate::network::listener) fn retire(self: pin::Pin<&mut Self>) {
        if self.mode.is_stopped() && self.mode.in_flight() == 0 {
            // Every exact accept borrow has ended; cancellation submission alone
            // leaves a live flight and cannot release this pinned descriptor.
            // Drop queues native close for the driver's bounded maintenance.
            drop(self.project().fd.get_mut().take());
        }
    }

    fn defer(
        mut self: pin::Pin<&mut Self>,
        now: clock::Moment<'d>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
    ) {
        if self.mode.is_stopped() {
            return;
        }
        *self.as_mut().project().retry = Some(now.clamp_add(RETRY_DELAY));
        self.pause(driver);
    }

    pub(in crate::network::listener) fn pause(
        self: pin::Pin<&mut Self>,
        driver: &mut driver::life::Lifecycle<'d, impl dope_core::io::Report>,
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
        proof: &mut finish::Finish<'_, 'd, impl dope_core::io::Report>,
    ) {
        let this = self.project();
        *this.retry = None;
        this.mode.finish(proof);
    }

    pub(in crate::network::listener) fn release(
        self: pin::Pin<&mut Self>,
        admit: Admission<'d, ID>,
    ) {
        self.project().quota.release(admit);
    }

    fn admit(
        self: pin::Pin<&mut Self>,
        key: pool::Key<'d, ID>,
        ip: net::IpAddr,
    ) -> Result<Option<Admission<'d, ID>>, peers::Full> {
        self.project().quota.admit(key, ip)
    }
}
