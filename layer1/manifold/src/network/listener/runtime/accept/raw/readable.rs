use crate::{
    app::env,
    network::{
        conn::setup,
        listener::{
            self, handler,
            native::Ordinary,
            runtime::accept::{
                self,
                sealed::installs::{self, Offer},
            },
        },
    },
};
use dope_core::{
    Errno,
    dope_sys::io::{
        reactor::{
            complete::flags::Flow,
            event::{Report, kind},
        },
        socket::{accept::Batch as _, addr},
    },
    driver::{
        self,
        life::{self, finish},
        retained::{arm, flight},
        route::{self, Identity},
        schedule,
    },
    io::{event::net::accept::Failure, socket},
};
use o3::{depot::capacity::Count, mem::slot};
use std::{ops::ControlFlow, pin::Pin, task::Poll};
pub(super) enum Phase {
    Poll,
    Readable,
    Stopped,
}

pub struct State<'d, ID: Identity> {
    pub(super) poll: arm::State<'d, <ID as route::Materialize<kind::Poll>>::With>,
    pub(super) phase: Phase,
    pub(super) peer: bool,
}

impl<'d, ID: Identity> accept::raw::Control<'d, <ID as route::Materialize<kind::Poll>>::With>
    for State<'d, ID>
{
    fn is_stopped(&self) -> bool {
        matches!(self.phase, Phase::Stopped)
    }
    fn is_active(&self) -> bool {
        self.poll.is_live()
    }
    fn stop(&mut self, driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>) {
        self.phase = Phase::Stopped;
        self.poll.stop(driver);
    }
    fn multishot(
        &mut self,
    ) -> Option<&mut arm::State<'d, <ID as route::Materialize<kind::Poll>>::With>> {
        None
    }
    fn finish(
        &mut self,
        finish: &mut finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) {
        self.poll.finish(finish);
        self.phase = Phase::Stopped;
    }
    fn progress(
        &self,
        room: Count,
        retry: bool,
        _: driver::Reference<'d>,
    ) -> ControlFlow<(), bool> {
        if self.poll.is_live() {
            return self.poll.progress();
        }
        if self.is_stopped() || retry || room == Count::EMPTY {
            return ControlFlow::Continue(false);
        }
        match self.phase {
            Phase::Readable => ControlFlow::Break(()),
            Phase::Poll | Phase::Stopped => self.poll.progress(),
        }
    }
}

pub(super) fn drain<'w, 'd: 'w, ID, A, E>(
    root: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID, Native = Ordinary>,
    E: env::Spec<Wire = A::Wire>,
{
    if root.accept.mode.peer {
        batch::<true, _, _, _>(root, turn, driver);
    } else {
        batch::<false, _, _, _>(root, turn, driver);
    }
}

fn batch<'w, 'd: 'w, const PEER: bool, ID, A, E>(
    mut root: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID, Native = Ordinary>,
    E: env::Spec<Wire = A::Wire>,
{
    let mut peer = addr::Storage::empty();
    while turn.reborrow().maint().permit().is_some() {
        match installs::install(
            root.as_mut(),
            Readable::<PEER>(&mut peer),
            turn.reborrow(),
            driver,
        ) {
            Ok(true) => {}
            Ok(false) => break,
            Err(error) if error.is_block() => {
                root.as_mut().project().accept.project().mode.phase = Phase::Poll;
                break;
            }
            Err(error) => {
                let fields = root.as_mut().project();
                let cause = Failure::Syscall(error);
                let target = accept::edge::<ID>(driver.driver_ref(), fields.accept.capacity);
                driver.accept_error(
                    target.operation::<kind::Accept>().erase_route(),
                    cause,
                    Flow::Last,
                );
                if cause.is_retryable() {
                    continue;
                }
                if dope_core::Backend::is_resource(error) {
                    fields.accept.defer(turn.clock().now(), driver);
                } else {
                    fields
                        .accept
                        .failed(listener::AcceptError::Completion(cause));
                    root.as_mut().seal(driver);
                }
                break;
            }
        }
    }
}

struct Readable<'a, const PEER: bool>(&'a mut addr::Storage);

impl<'d, const PEER: bool, ID: Identity> Offer<'d, ID> for Readable<'_, PEER> {
    type Native = Ordinary;
    type Socket = socket::raw::Accepted;
    type Bound<'p>
        = slot::Occupied<'p, setup::Owned<'d>>
    where
        'd: 'p;
    type Error = Errno;
    fn take(self, source: &socket::raw::Listener<'d, ID>) -> accept::Offered<Self::Socket, Errno> {
        if PEER {
            let fd = source.accept((&mut *self.0).into())?;
            Ok((fd, self.0.to_std().map(|address| Some(address.ip()))))
        } else {
            Ok((source.accept(addr::Output::NONE)?, Ok(None)))
        }
    }

    fn bind<'p>(
        socket: socket::raw::Accepted,
        source: &socket::raw::Listener<'d, ID>,
        target: route::Target<'d, ID>,
        place: slot::raw::Vacant<'p, setup::Owned<'d>>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Self::Bound<'p>, listener::AcceptError>
    where
        'd: 'p,
    {
        setup::raw::try_install(place, source, socket, target.dispatch()).map_err(
            |(cause, close)| {
                if let Some(error) = close {
                    driver.close_error(target, error);
                }
                cause
            },
        )
    }

    fn tune<'p>(
        socket: Self::Bound<'p>,
        source: &socket::raw::Listener<'d, ID>,
        _: route::Target<'d, ID>,
        _: &flight::raw::Slots<'d, ID>,
        _: &mut driver::Local<'d>,
    ) -> accept::Tuned<Self::Bound<'p>, Self::Bound<'p>>
    where
        'd: 'p,
    {
        match source.tune(socket.as_ref()) {
            Ok(()) => Ok((socket, Poll::Ready(Ok(())))),
            Err(error) => Err((socket, error)),
        }
    }
}
