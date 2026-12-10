use std::{net::IpAddr, ops::ControlFlow, pin::Pin, task::Poll};

use dope_core::{
    dope_sys::io::{reactor::event::Report, socket::addr},
    driver::{
        self,
        life::{self, finish},
        result::SubmitError,
        retained::flight,
        route::{self, Identity, indices::Edge, table::conn::Capacity},
        schedule::clock,
    },
    io::socket::pending::Cause,
};
use dope_runtime::random;
use o3::{
    alloc,
    base::{num::Epoch, time::Positive},
    depot::capacity::Count,
};

use crate::{
    app::{
        creation,
        env::{self, quota::PerIp},
    },
    network::{
        conn::pool,
        listener::{self, AcceptError, Watch, handler, native},
    },
};
use sealed::peers::Peers;

pub(in crate::network::listener) mod mode;
pub(in crate::network::listener) mod open;
pub(in crate::network::listener) mod raw;
pub(in crate::network::listener) mod sealed;

type Offered<S, E> = Result<(S, Result<Option<IpAddr>, addr::Error>), E>;
type Tuned<C, B> = Result<(C, Poll<Result<(), Cause>>), (B, dope_core::Errno)>;

type Slots<'d, ID, N> = flight::raw::Slots<'d, <N as raw::Source>::Route<ID>>;
type Binding<'n, 'd, ID, N> = (
    Accept<'n, 'd, ID, N, ()>,
    flight::Need<<N as raw::Source>::Route<ID>>,
);

#[repr(transparent)]
pub(in crate::network::listener) struct Admission<'d, ID: Identity>(pool::Physical<'d, ID>);

const RETRY_DELAY: Positive = Positive::from_millis::<10>();

#[pin_project::pin_project(!Unpin, project = Fields)]
pub(in crate::network::listener) struct Accept<
    'n,
    'd,
    ID: Identity,
    N: native::Policy,
    F = Slots<'d, ID, N>,
> {
    fd: Option<N::Listener<'d, ID>>,
    flights: F,
    mode: N::State<'d, ID>,
    capacity: Capacity,
    quota: Option<Peers<'d, ID>>,
    pub(in crate::network::listener) watch: &'n Watch<'d>,
    pub(in crate::network::listener) retry: Option<clock::Deadline<'d>>,
}

pub(in crate::network::listener) struct Prepared<'d, ID: Identity, N: native::Policy> {
    capacity: Capacity,
    pub(in crate::network::listener) permit: N::Reservation<'d, ID>,
    peer_address: bool,
    quota: Option<Peers<'d, ID>>,
}

impl<'d, ID: Identity, N: native::Policy> Prepared<'d, ID, N> {
    pub(in crate::network::listener) fn try_new(
        capacity: Capacity,
        policy: PerIp,
        hash: random::HashState<'d>,
        driver: driver::Reference<'d>,
    ) -> Result<Self, creation::Error> {
        let (permit, maximum) = N::reserve::<ID>(driver)?;
        let actual = capacity.entries().get();
        if actual > maximum {
            return Err(creation::Error::Config(
                crate::ConfigError::ListenerAcceptCapacity { actual, maximum },
            ));
        }
        let limit = policy.limit();
        Ok(Self {
            capacity,
            permit,
            peer_address: limit.is_some(),
            quota: match limit {
                Some(limit) if limit < capacity.count() => Some(
                    Peers::try_new(capacity, limit, hash).map_err(creation::Error::Allocation)?,
                ),
                _ => None,
            },
        })
    }

    pub(in crate::network::listener) fn bind<'n>(
        self,
        fd: N::Listener<'d, ID>,
        peer: bool,
        watch: &'n Watch<'d>,
        driver: driver::Reference<'d>,
    ) -> Result<Binding<'n, 'd, ID, N>, alloc::Error> {
        let (mode, need) = N::prepare::<ID>(driver, self.capacity, peer || self.peer_address)?;
        Ok((
            Accept {
                fd: Some(fd),
                flights: (),
                mode,
                capacity: self.capacity,
                quota: self.quota,
                watch,
                retry: None,
            },
            need,
        ))
    }
}

impl<'n, 'd, ID: Identity, N: native::Policy> Accept<'n, 'd, ID, N, ()> {
    pub(in crate::network::listener) fn commit(
        self,
        flights: Slots<'d, ID, N>,
    ) -> Accept<'n, 'd, ID, N> {
        let Self {
            fd,
            flights: (),
            mode,
            capacity,
            quota,
            watch,
            retry,
        } = self;
        Accept {
            fd,
            flights,
            mode,
            capacity,
            quota,
            watch,
            retry,
        }
    }
}

impl<'d, ID: Identity, N: native::Policy> Accept<'_, 'd, ID, N> {
    pub(in crate::network::listener) fn failed(self: Pin<&mut Self>, error: AcceptError) {
        self.watch.record(error);
    }

    pub(in crate::network::listener) fn stop_accept(
        mut self: Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.as_mut().project();
        *this.retry = None;
        raw::Control::stop(this.mode, driver);
        self.retire(driver);
    }

    fn retire(
        self: Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if raw::Control::is_stopped(&self.mode) && !raw::Control::is_active(&self.mode) {
            let this = self.project();
            if let Some(fd) = this.fd.take()
                && let Some(error) = N::close::<ID>(fd)
            {
                driver.close_error(edge::<ID>(driver.driver_ref(), *this.capacity), error);
            }
        }
    }

    fn defer(
        mut self: Pin<&mut Self>,
        now: clock::Moment<'d>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if !raw::Control::is_stopped(&self.mode) {
            *self.as_mut().project().retry = Some(now.clamp_add(RETRY_DELAY));
            self.pause(driver);
        }
    }

    fn pause(
        self: Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if let Some(arm) = raw::Control::multishot(self.project().mode) {
            arm.stop(driver);
        }
    }

    pub(in crate::network::listener) fn is_active(&self) -> bool {
        raw::Control::is_active(&self.mode)
    }

    pub(in crate::network::listener) fn finish(
        self: Pin<&mut Self>,
        driver: driver::Reference<'d>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        *this.retry = None;
        raw::Control::finish(this.mode, proof);
        if let Some(fd) = this.fd.take()
            && let Some(error) = N::close::<ID>(fd)
        {
            proof.close_error(edge::<ID>(driver, *this.capacity), error);
        }
    }

    pub(in crate::network::listener) fn release(self: Pin<&mut Self>, admit: Admission<'d, ID>) {
        if let Some(peers) = self.project().quota {
            peers.release(admit);
        }
    }

    pub(in crate::network::listener) fn progress(
        &self,
        room: Count,
        driver: driver::Reference<'d>,
    ) -> ControlFlow<(), bool> {
        if self.fd.is_none() {
            return ControlFlow::Continue(false);
        }
        raw::Control::progress(&self.mode, room, self.retry.is_some(), driver)
    }

    fn is_due(self: Pin<&mut Self>, clock: clock::Clock<'_, 'd>) -> bool {
        let retry = self.project().retry;
        match *retry {
            Some(until) if !until.is_due(clock.now()) => false,
            Some(_) => {
                *retry = None;
                true
            }
            None => true,
        }
    }
}

fn submit_failed<'w, 'd: 'w, ID, A, E>(
    mut root: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    error: SubmitError,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    root.as_mut()
        .project()
        .accept
        .failed(AcceptError::Submit(error));
    root.seal(driver);
}

fn edge<'d, ID: Identity>(driver: driver::Reference<'d>, cap: Capacity) -> route::Target<'d, ID> {
    driver
        .targets()
        .bind(Edge::from(cap).slot(), Epoch::INITIAL)
}
