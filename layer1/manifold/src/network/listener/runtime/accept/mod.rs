use std::{ops::ControlFlow, pin::Pin, task::Poll};

use dope_core::{
    dope_sys::io::reactor::event::Report,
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
    base::{cell::region, num::Epoch, time::Positive},
    depot::{capacity::Count, map::keyed::linked},
};

use crate::{
    app::{creation, env::quota},
    network::listener::{self, AcceptError, Watch, handler, native, topology},
};
use capture::Capture;
use sealed::peers::Book;

pub(in crate::network::listener) mod capture;
pub(in crate::network::listener) mod mode;
pub(in crate::network::listener) mod open;
pub(in crate::network::listener) mod sealed;
pub(in crate::network::listener) use sealed::{Complete, Control, NoPeer, Scratch, Source};

type Offered<S, P, E, X> = Result<(S, Result<P, X>), E>;
type Tuned<C, B> = Result<(C, Poll<Result<(), Cause>>), (B, dope_core::Errno)>;

type Slots<'d, ID, N, C> =
    flight::raw::Slots<'d, <N as Source>::Route<ID>, <N as Source>::Output<'d, C>>;
type Binding<'n, 'd, ID, N, C> = (
    Accept<'n, 'd, ID, N, C, ()>,
    flight::Need<<N as Source>::Route<ID>, 1, <N as Source>::Output<'d, C>>,
);

#[repr(transparent)]
pub struct Admission<'d, ID: Identity>(linked::Seat<crate::Lane<'d, ID>>);

fn release<'d, ID: Identity>(
    quota: &mut Option<impl Book<'d, ID>>,
    admit: Option<Admission<'d, ID>>,
) {
    if let (Some(book), Some(admit)) = (quota, admit) {
        book.release(admit);
    }
}

const RETRY_DELAY: Positive = Positive::from_millis::<10>();

#[pin_project::pin_project(!Unpin, project = Fields)]
pub(in crate::network::listener) struct Accept<
    'n,
    'd,
    ID: Identity,
    N: native::Policy,
    C: Capture,
    F = Slots<'d, ID, N, C>,
> {
    fd: Option<N::Listener<'d, ID>>,
    flights: F,
    mode: N::State<'d, ID, C>,
    capacity: Capacity,
    quota: Option<C::Book<'d, ID>>,
    pub(in crate::network::listener) watch: &'n Watch<'d>,
    pub(in crate::network::listener) retry: Option<clock::Deadline<'d>>,
}

pub(in crate::network::listener) struct Prepared<'d, ID: Identity, N: native::Policy, Q> {
    capacity: Capacity,
    pub(in crate::network::listener) permit: N::Reservation<'d, ID>,
    quota: Q,
}

impl<'d, ID: Identity + 'd, N: native::Policy, Q> Prepared<'d, ID, N, Q> {
    pub(in crate::network::listener) fn try_new<F, P>(
        capacity: Capacity,
        per_ip: F::PerIp,
        hash: random::HashState<'d>,
        driver: driver::Reference<'d>,
        lane: region::Token<crate::Lane<'d, ID>>,
    ) -> Result<Self, creation::Error>
    where
        F: quota::Family<Quota<'d, ID> = Q>,
        P: quota::Policy,
    {
        let (permit, maximum) = N::reserve::<ID>(driver)?;
        let actual = capacity.entries().get();
        if actual > maximum {
            return Err(creation::Error::Config(
                crate::ConfigError::ListenerAcceptCapacity { actual, maximum },
            ));
        }
        Ok(Self {
            capacity,
            permit,
            quota: F::quota::<ID, P>(per_ip, capacity, hash, lane)
                .map_err(creation::Error::Allocation)?,
        })
    }

    pub(in crate::network::listener) fn bind<'n, F, H>(
        self,
        fd: N::Listener<'d, ID>,
        watch: &'n Watch<'d>,
        driver: driver::Reference<'d>,
    ) -> Result<Binding<'n, 'd, ID, N, H::Capture>, alloc::Error>
    where
        F: quota::Family<Quota<'d, ID> = Q>,
        H: handler::For<F>,
    {
        let (select, quota) = H::select::<ID>(self.quota);
        let (mode, need) = N::prepare::<ID, H::Capture>(driver, self.capacity, select)?;
        Ok((
            Accept {
                fd: Some(fd),
                flights: (),
                mode,
                capacity: self.capacity,
                quota,
                watch,
                retry: None,
            },
            need,
        ))
    }
}

impl<'n, 'd, ID: Identity, N: native::Policy, C: Capture> Accept<'n, 'd, ID, N, C, ()> {
    pub(in crate::network::listener) fn commit(
        self,
        flights: Slots<'d, ID, N, C>,
    ) -> Accept<'n, 'd, ID, N, C> {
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

impl<'d, ID: Identity, N: native::Policy, C: Capture> Accept<'_, 'd, ID, N, C> {
    pub(in crate::network::listener) fn failed(self: Pin<&mut Self>, error: AcceptError) {
        self.watch.0.record(error);
    }

    pub(in crate::network::listener) fn stop_accept(
        mut self: Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.as_mut().project();
        *this.retry = None;
        Control::stop(this.mode, driver);
        self.retire(driver);
    }

    fn retire(
        self: Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if Control::is_stopped(&self.mode) && !Control::is_active(&self.mode) {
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
        if !Control::is_stopped(&self.mode) {
            *self.as_mut().project().retry = Some(now.clamp_add(RETRY_DELAY));
            self.pause(driver);
        }
    }

    fn pause(
        self: Pin<&mut Self>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        if let Some(arm) = Control::multishot(self.project().mode) {
            arm.stop(driver);
        }
    }

    pub(in crate::network::listener) fn is_active(&self) -> bool {
        Control::is_active(&self.mode)
    }

    pub(in crate::network::listener) fn finish(
        self: Pin<&mut Self>,
        driver: driver::Reference<'d>,
        proof: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        let this = self.project();
        *this.retry = None;
        Control::finish(this.mode, proof);
        if let Some(fd) = this.fd.take()
            && let Some(error) = N::close::<ID>(fd)
        {
            proof.close_error(edge::<ID>(driver, *this.capacity), error);
        }
    }

    pub(in crate::network::listener) fn release(
        self: Pin<&mut Self>,
        admit: Option<Admission<'d, ID>>,
    ) {
        release(self.project().quota, admit);
    }

    pub(in crate::network::listener) fn progress(
        &self,
        room: Count,
        driver: driver::Reference<'d>,
    ) -> ControlFlow<(), bool> {
        if self.fd.is_none() {
            return ControlFlow::Continue(false);
        }
        Control::progress(&self.mode, room, self.retry.is_some(), driver)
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

fn submit_failed<'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
    mut root: Pin<&mut listener::Listener<'_, 'w, 'd, P>>,
    error: SubmitError,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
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
