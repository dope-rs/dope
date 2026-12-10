pub(in crate::network::listener::runtime::accept) mod installs;
pub(in crate::network::listener::runtime::accept) mod peers;

use dope_core::dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Entry, Item, Report, kind},
};
use std::pin;

use dope_core::{
    driver::{
        life,
        retained::{
            accept::{Retire, Retired},
            arm, flight,
        },
        route::{self, Identity},
        schedule,
    },
    io::{event::net::accept::Failure, fd::handles},
};
use o3::mem::slot;

use crate::{
    app::env,
    network::listener::{
        self,
        handler::{self, failures},
        native::Fixed,
        runtime::accept::{self, mode},
    },
};

type Accepted<'event, 'd> = slot::Occupied<
    'event,
    Entry<flight::Complete<'d>, kind::Accept, Item<Result<handles::Descriptor<'d>, Failure>>>,
>;

pub(in crate::network::listener) fn accept<'event, 'watch, 'w, 'd: 'w, ID, A, E>(
    mut root: pin::Pin<&mut listener::Listener<'watch, 'w, 'd, ID, A, E>>,
    done: Accepted<'event, 'd>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID, Native = Fixed>,
    A::WireFailure: failures::Policy<'w, 'd, A, ID>,
    E: env::Spec<Wire = A::Wire>,
{
    let accepted = {
        let (token, flow, outcome) = Entry::accepted(done);
        let mut this = root.as_mut().project();
        let (fd, peer) = match this.accept.as_mut().project().mode {
            mode::Mode::Multishot { arm, .. } => {
                match arm.complete(token, flow) {
                    arm::Disposition::Discard => {
                        discard(this.accept.as_mut(), outcome, driver);
                        return;
                    }
                    arm::Disposition::Retiring => {
                        retiring(this.accept.as_mut(), token, flow, outcome, turn, driver);
                        return;
                    }
                    arm::Disposition::Deliver | arm::Disposition::Probe => {}
                }
                match outcome {
                    Ok(fd) => (fd, None),
                    Err(cause) => {
                        let defer = cause.can_defer(driver);
                        failed(
                            this.accept.as_mut(),
                            token,
                            cause,
                            flow,
                            defer,
                            turn,
                            driver,
                        );
                        return;
                    }
                }
            }
            mode::Mode::Oneshot(lanes) => {
                if matches!(flow, Flow::More) {
                    discard(this.accept.as_mut(), outcome, driver);
                    return;
                }
                let Some(mode::Turn {
                    ordinal,
                    lane,
                    cursor,
                }) = lanes.resolve(token.epoch())
                else {
                    discard(this.accept.as_mut(), outcome, driver);
                    return;
                };
                let retired = match lane.retire(token) {
                    Retire::Stale => {
                        discard(this.accept.as_mut(), outcome, driver);
                        return;
                    }
                    Retire::Done(retired) => retired,
                };
                *cursor = ordinal;
                match (retired, outcome) {
                    (Retired::Terminal(terminal), Ok(fd)) => match terminal.into_addr() {
                        Ok(address) => (fd, Some(address.ip())),
                        Err(cause) => {
                            this.accept.as_mut().retire(driver);
                            <A::WireFailure as failures::Policy<'w, 'd, A, ID>>::open_failed(
                                this.app.as_mut(),
                                failures::Open::Peer(cause),
                            );
                            driver.release(fd);
                            return;
                        }
                    },
                    (Retired::Terminal(terminal), Err(cause)) => {
                        let defer = terminal.can_defer(&cause, driver);
                        failed(
                            this.accept.as_mut(),
                            token,
                            cause,
                            flow,
                            defer,
                            turn,
                            driver,
                        );
                        return;
                    }
                    (Retired::Cancelled, outcome) => {
                        retiring(this.accept.as_mut(), token, flow, outcome, turn, driver);
                        return;
                    }
                }
            }
        };
        this.accept.as_mut().retire(driver);
        if !this.schedule.is_open() {
            driver.release(fd);
            return;
        }
        Offered { fd, peer }
    };
    if let Err(never) = installs::install(root, accepted, turn, driver) {
        match never {}
    }
}

fn discard<'event, 'watch, 'd, ID: Identity>(
    mut accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID, Fixed>>,
    outcome: Result<slot::Occupied<'event, handles::Descriptor<'d>>, Failure>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) {
    if let Ok(fd) = outcome {
        driver.release(fd);
    }
    accept.as_mut().retire(driver);
}

fn retiring<'event, 'watch, 'd, ID: Identity>(
    accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID, Fixed>>,
    target: route::Erased<'d, kind::Accept>,
    flow: Flow,
    outcome: Result<slot::Occupied<'event, handles::Descriptor<'d>>, Failure>,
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

fn failed<'watch, 'd, ID: Identity>(
    mut accept: pin::Pin<&mut listener::Accept<'watch, 'd, ID, Fixed>>,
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

use crate::network::Setup;
use dope_core::{
    Backend,
    dope_sys::io::socket::option::Source as _,
    driver,
    io::{fd::handles::Descriptor, socket::option},
};
use std::{convert::Infallible, net::IpAddr, task::Poll};
struct Offered<'e, 'd> {
    fd: slot::Occupied<'e, Descriptor<'d>>,
    peer: Option<IpAddr>,
}

impl<'e, 'd, ID: Identity> installs::Offer<'d, ID> for Offered<'e, 'd> {
    type Native = Fixed;
    type Socket = slot::Occupied<'e, Descriptor<'d>>;
    type Bound<'p>
        = (Self::Socket, slot::raw::Vacant<'p, Setup<'d>>)
    where
        'd: 'p;
    type Error = Infallible;

    fn take(
        self,
        _: &<Fixed as accept::raw::Source>::Listener<'d, ID>,
    ) -> accept::Offered<Self::Socket, Infallible> {
        Ok((self.fd, Ok(self.peer)))
    }

    fn bind<'p>(
        socket: Self::Socket,
        _: &<Fixed as accept::raw::Source>::Listener<'d, ID>,
        _: route::Target<'d, ID>,
        place: slot::raw::Vacant<'p, Setup<'d>>,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Self::Bound<'p>, listener::AcceptError>
    where
        'd: 'p,
    {
        Ok((socket, place))
    }

    fn tune<'p>(
        (socket, place): Self::Bound<'p>,
        source: &<Fixed as accept::raw::Source>::Listener<'d, ID>,
        target: route::Target<'d, ID>,
        flights: &flight::raw::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> accept::Tuned<slot::Occupied<'p, Setup<'d>>, Self::Bound<'p>>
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
                    return Ok((place.insert(Setup::Tuning(owner)), Poll::Pending));
                }
                Err(rejected) => {
                    let (fd, cause) = rejected.into_parts();
                    return Ok((place.insert(Setup::Idle(fd)), Poll::Ready(Err(cause))));
                }
            }
        };
        fd.ready_handle().set_target(target.dispatch());
        Ok((place.insert(Setup::Connected(fd)), Poll::Ready(Ok(()))))
    }

    fn decline(self, driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>) {
        driver.release(self.fd)
    }
}
