pub(in crate::network::listener::runtime::accept) mod installs;
pub(in crate::network::listener::runtime::accept) mod peers;
mod source;

pub(in crate::network::listener) use source::{Complete, Control, NoPeer, Scratch, Source};

use dope_core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Report, kind},
};
use std::pin;

use dope_core::{
    driver::{
        life,
        retained::flight,
        route::{self, Identity},
        schedule,
    },
    io::event::net::accept::Failure,
    io::event::{Entry, Item},
};
use o3::mem::slot;

use crate::network::listener::{
    self,
    handler::{
        self,
        failures::{self, Policy as _},
    },
    native::{self, Fixed},
    runtime::accept::{self, capture::Capture},
    topology,
};

type Accepted<'event, 'd> =
    slot::Occupied<'event, Entry<'d, kind::Accept, Item<Result<Descriptor<'d>, Failure>>>>;

use dope_core::dope_sys::io::socket::addr;

pub trait Invalid: Copy {
    fn cause(self) -> addr::Error;
}

impl Invalid for Infallible {
    fn cause(self) -> addr::Error {
        match self {}
    }
}

impl Invalid for addr::Error {
    fn cause(self) -> addr::Error {
        self
    }
}

type Target<'d> = route::Erased<'d, kind::Accept>;
type Outcome<'e, 'd> = Result<slot::Occupied<'e, Descriptor<'d>>, Failure>;

pub enum Rejected<'e, 'd, X> {
    Discard(Outcome<'e, 'd>),
    Retiring(Target<'d>, Flow, Outcome<'e, 'd>),
    Failed(Target<'d>, Flow, Failure, bool),
    Invalid(slot::Occupied<'e, Descriptor<'d>>, X),
}

type WireFailure<'w, 'd, P> = <listener::App<'w, 'd, P> as handler::Application<
    'w,
    'd,
    listener::Id<'w, 'd, P>,
>>::WireFailure;

fn reject<'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
    root: pin::Pin<&mut listener::Listener<'_, 'w, 'd, P>>,
    rejected: Rejected<'_, 'd, <P::Capture as Capture>::Invalid>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    let this = root.project();
    match rejected {
        Rejected::Discard(outcome) => discard(this.accept, outcome, driver),
        Rejected::Retiring(token, flow, outcome) => {
            retiring(this.accept, token, flow, outcome, turn, driver);
        }
        Rejected::Failed(token, flow, cause, defer) => {
            failed(this.accept, token, cause, flow, defer, turn, driver);
        }
        Rejected::Invalid(fd, cause) => {
            this.accept.retire(driver);
            WireFailure::<'w, 'd, P>::open_failed(this.app, failures::Open::Peer(cause.cause()));
            driver.release(fd);
        }
    }
}

fn discard<'event, 'watch, 'd, ID: Identity, N: native::Policy, C: Capture>(
    mut accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID, N, C>>,
    outcome: Outcome<'event, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    if let Ok(fd) = outcome {
        driver.release(fd);
    }
    accept.as_mut().retire(driver);
}

fn retiring<'event, 'watch, 'd, ID: Identity, N: native::Policy, C: Capture>(
    accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID, N, C>>,
    target: route::Erased<'d, kind::Accept>,
    flow: Flow,
    outcome: Outcome<'event, 'd>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    match outcome {
        Err(cause) if !matches!(cause, Failure::Syscall(error) if error.is_canceled()) => {
            let defer = cause.can_defer(driver);
            failed(accept, target, cause, flow, defer, turn, driver);
        }
        outcome => discard(accept, outcome, driver),
    }
}

fn failed<'watch, 'd, ID: Identity, N: native::Policy, C: Capture>(
    mut accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID, N, C>>,
    target: route::Erased<'d, kind::Accept>,
    cause: Failure,
    flow: Flow,
    defer: bool,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    accept.as_mut().retire(driver);
    let retry = if cause.is_retryable() || defer {
        true
    } else if cause.is_resource() {
        accept.as_mut().defer(turn.clock().now(), driver);
        true
    } else {
        false
    };
    if !retry {
        accept
            .as_mut()
            .failed(listener::AcceptError::Completion(cause));
    }
    driver.accept_error(target, cause, flow);
    if !retry {
        accept.as_mut().stop_accept(driver);
    }
}

use crate::network::{Setup, conn::setup::Phase};
use dope_core::{
    Backend,
    dope_sys::io::socket::option::Source as _,
    driver,
    io::{
        fd::handles::Descriptor,
        socket::{self, option},
    },
};
use std::{convert::Infallible, task::Poll};

impl<'e, 'd, ID: Identity, C: Capture> installs::Offer<'e, 'd, ID, C> for Accepted<'e, 'd> {
    type Native = Fixed;
    type Socket = slot::Occupied<'e, Descriptor<'d>>;
    type Bound<'p, B>
        = (Self::Socket, slot::Vacant<'p, Setup<'d>, B>)
    where
        'd: 'p;
    type Error = Infallible;
    type Ready<'p> = (Self::Socket, C::Peer<'p>);

    fn prepare<'p>(
        self,
        mode: &'p mut C::Fixed<'d, ID>,
        flights: &'p mut accept::Slots<'d, ID, Fixed, C>,
        open: bool,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Self::Ready<'p>, Rejected<'e, 'd, C::Invalid>> {
        let (token, flow, outcome) = Entry::accepted(self);
        let (fd, peer) = Complete::<ID, C>::complete(mode, flights, token, flow, outcome, driver)?;
        if open {
            Ok((fd, peer))
        } else {
            Err(Rejected::Discard(Ok(fd)))
        }
    }

    fn take<'p>(
        (fd, peer): Self::Ready<'p>,
        _: &<Fixed as Source>::Listener<'d, ID>,
    ) -> accept::Offered<Self::Socket, C::Peer<'p>, Infallible, C::Invalid>
    where
        'e: 'p,
    {
        Ok((fd, Ok(peer)))
    }

    fn bind<'p, B>(
        socket: Self::Socket,
        _: &<Fixed as Source>::Listener<'d, ID>,
        _: route::Target<'d, ID>,
        place: slot::Vacant<'p, Setup<'d>, B>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Self::Bound<'p, B>, listener::AcceptError>
    where
        'd: 'p,
    {
        Ok((socket, place))
    }

    fn tune<'p, B>(
        (socket, place): Self::Bound<'p, B>,
        source: &<Fixed as Source>::Listener<'d, ID>,
        target: route::Target<'d, ID>,
        flights: &flight::raw::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> accept::Tuned<slot::Occupied<'p, Setup<'d>, B>, Self::Bound<'p, B>>
    where
        'd: 'p,
    {
        let options = source.1.as_ref();
        let fd = socket.into_inner();
        let fd = if !Backend::CHECK_EMPTY_TUNING && options.is_none() {
            fd
        } else {
            match flights.tune(driver, target, fd, options) {
                Ok(option::Tuning::Applied(fd)) => fd,
                Ok(option::Tuning::Pending(owner)) => {
                    return Ok((
                        place.insert(Setup::new(Phase::Tuning(owner))),
                        Poll::Pending,
                    ));
                }
                Err(rejected) => {
                    let (fd, cause) = rejected.into_parts();
                    return Ok((
                        place.insert(Setup::new(Phase::Idle(fd))),
                        Poll::Ready(Err(cause)),
                    ));
                }
            }
        };
        socket::raw::Endpoint::receiver(&fd).set_target(target.dispatch());
        Ok((
            place.insert(Setup::new(Phase::Connected(fd))),
            Poll::Ready(Ok(())),
        ))
    }

    fn decline(
        (fd, _): Self::Ready<'_>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        driver.release(fd)
    }
}
