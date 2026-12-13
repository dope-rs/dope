use crate::network::{
    Owned,
    conn::setup,
    listener::{
        self, handler,
        native::Ordinary,
        runtime::accept::{
            self,
            capture::Capture,
            sealed::{
                Rejected,
                installs::{self, Offer},
            },
        },
        topology,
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

pub struct Readable<'d, ID: Identity, S> {
    pub(super) poll: arm::State<'d, <ID as route::Materialize<kind::Poll>>::With>,
    pub(super) phase: Phase,
    pub(in crate::network::listener::runtime::accept) peer: S,
}

#[derive(Clone, Copy)]
pub struct NoPeer;

pub trait Scratch<'p> {
    type Select;
    type View;

    fn new(select: Self::Select) -> Self;

    fn output(&mut self) -> addr::Output<'_>;

    fn view(&'p self) -> Self::View;
}

impl<'p> Scratch<'p> for NoPeer {
    type Select = ();
    type View = Self;

    fn new((): ()) -> Self {
        Self
    }

    fn output(&mut self) -> addr::Output<'_> {
        addr::Output::NONE
    }

    fn view(&'p self) -> Self {
        *self
    }
}

impl<'p> Scratch<'p> for addr::Storage {
    type Select = ();
    type View = &'p addr::Storage;

    fn new((): ()) -> Self {
        Self::empty()
    }

    fn output(&mut self) -> addr::Output<'_> {
        self.into()
    }

    fn view(&'p self) -> &'p addr::Storage {
        self
    }
}

impl<'p> Scratch<'p> for Option<addr::Storage> {
    type Select = bool;
    type View = Option<&'p addr::Storage>;

    fn new(select: bool) -> Self {
        select.then(addr::Storage::empty)
    }

    fn output(&mut self) -> addr::Output<'_> {
        self.as_mut().map_or(addr::Output::NONE, Into::into)
    }

    fn view(&'p self) -> Option<&'p addr::Storage> {
        self.as_ref()
    }
}

impl<'d, ID: Identity, S> super::Control<'d, <ID as route::Materialize<kind::Poll>>::With>
    for Readable<'d, ID, S>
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

pub(super) fn batch<'w, 'd: 'w, P: topology::Spec<'w, 'd>>(
    mut root: Pin<&mut listener::Listener<'_, 'w, 'd, P>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    P::App: handler::Application<'w, 'd, P::Id, Native = Ordinary>,
{
    let mut peer = <P::Capture as Capture>::Scratch::new(root.accept.mode.peer);
    while turn.reborrow().maint().permit().is_some() {
        match installs::install(root.as_mut(), &mut peer, turn.reborrow(), driver) {
            Ok(true) => {}
            Ok(false) => break,
            Err(error) if error.is_block() => {
                root.as_mut().project().accept.project().mode.phase = Phase::Poll;
                break;
            }
            Err(error) => {
                let fields = root.as_mut().project();
                let cause = Failure::Syscall(error);
                let target = accept::edge::<P::Id>(driver.driver_ref(), fields.accept.capacity);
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

impl<'e, 'd, ID: Identity, C: Capture> Offer<'e, 'd, ID, C> for &'e mut C::Scratch {
    type Native = Ordinary;
    type Socket = socket::raw::Accepted;
    type Bound<'p, B>
        = slot::Occupied<'p, Owned<'d>, B>
    where
        'd: 'p;
    type Error = Errno;
    type Ready<'p> = Self;

    fn prepare<'p>(
        self,
        _: &'p mut Readable<'d, ID, C::Select>,
        _: &'p mut accept::Slots<'d, ID, Ordinary, C>,
        _: bool,
        _: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Self, Rejected<'e, 'd, C::Invalid>> {
        Ok(self)
    }

    fn take<'p>(
        ready: Self,
        source: &socket::raw::Listener<'d, ID>,
    ) -> accept::Offered<Self::Socket, C::Peer<'p>, Errno, C::Invalid>
    where
        'e: 'p,
    {
        let fd = source.accept(ready.output())?;
        let storage: &'p C::Scratch = ready;
        Ok(C::decode(fd, storage.view()))
    }

    fn bind<'p, B>(
        socket: socket::raw::Accepted,
        source: &socket::raw::Listener<'d, ID>,
        target: route::Target<'d, ID>,
        place: slot::Vacant<'p, Owned<'d>, B>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Self::Bound<'p, B>, listener::AcceptError>
    where
        'd: 'p,
    {
        setup::try_install(place, source, socket, target.dispatch()).map_err(|(cause, close)| {
            if let Some(error) = close {
                driver.close_error(target, error);
            }
            cause
        })
    }

    fn tune<'p, B>(
        socket: Self::Bound<'p, B>,
        source: &socket::raw::Listener<'d, ID>,
        _: route::Target<'d, ID>,
        _: &flight::raw::Slots<'d, ID>,
        _: &mut driver::Local<'d>,
    ) -> accept::Tuned<Self::Bound<'p, B>, Self::Bound<'p, B>>
    where
        'd: 'p,
    {
        match source.tune(&socket.0) {
            Ok(()) => Ok((socket, Poll::Ready(Ok(())))),
            Err(error) => Err((socket, error)),
        }
    }
}
