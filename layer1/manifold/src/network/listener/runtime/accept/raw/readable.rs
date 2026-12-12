use crate::{
    app::env,
    network::{
        conn::setup,
        listener::{
            self, handler,
            native::Ordinary,
            runtime::accept::{
                self,
                capture::Capture,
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
use std::{marker::PhantomData, net::IpAddr, ops::ControlFlow, pin::Pin, task::Poll};
pub(super) enum Phase {
    Poll,
    Readable,
    Stopped,
}

pub struct State<'d, ID: Identity, S> {
    pub(super) poll: arm::State<'d, <ID as route::Materialize<kind::Poll>>::With>,
    pub(super) phase: Phase,
    pub(in crate::network::listener::runtime::accept) peer: S,
}

pub struct NoPeer;
pub struct ReadIp(addr::Storage);

pub enum Chosen {
    Skip(NoPeer),
    Read(ReadIp),
}

pub trait Scratch<S, P, X> {
    fn new(select: S) -> Self;

    fn output(&mut self) -> addr::Output<'_>;

    fn decode(&self) -> Result<P, X>;
}

impl<P: Default, X> Scratch<(), P, X> for NoPeer {
    fn new((): ()) -> Self {
        Self
    }

    fn output(&mut self) -> addr::Output<'_> {
        addr::Output::NONE
    }

    fn decode(&self) -> Result<P, X> {
        Ok(P::default())
    }
}

impl<P: From<IpAddr>, X: From<addr::Error>> Scratch<(), P, X> for ReadIp {
    fn new((): ()) -> Self {
        Self(addr::Storage::empty())
    }

    fn output(&mut self) -> addr::Output<'_> {
        (&mut self.0).into()
    }

    fn decode(&self) -> Result<P, X> {
        match self.0.to_std() {
            Ok(address) => Ok(P::from(address.ip())),
            Err(cause) => Err(X::from(cause)),
        }
    }
}

impl<P: Default + From<IpAddr>, X: From<addr::Error>> Scratch<bool, P, X> for Chosen {
    fn new(select: bool) -> Self {
        if select {
            Self::Read(<ReadIp as Scratch<(), P, X>>::new(()))
        } else {
            Self::Skip(NoPeer)
        }
    }

    fn output(&mut self) -> addr::Output<'_> {
        match self {
            Self::Skip(skip) => <NoPeer as Scratch<(), P, X>>::output(skip),
            Self::Read(read) => <ReadIp as Scratch<(), P, X>>::output(read),
        }
    }

    fn decode(&self) -> Result<P, X> {
        match self {
            Self::Skip(skip) => <NoPeer as Scratch<(), P, X>>::decode(skip),
            Self::Read(read) => <ReadIp as Scratch<(), P, X>>::decode(read),
        }
    }
}

impl<'d, ID: Identity, S> accept::raw::Control<'d, <ID as route::Materialize<kind::Poll>>::With>
    for State<'d, ID, S>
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

pub(super) fn batch<'w, 'd: 'w, ID, A, E>(
    mut root: Pin<&mut listener::Listener<'_, 'w, 'd, ID, A, E>>,
    turn: schedule::Turn<'_, 'd>,
    driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
) where
    ID: Identity + 'd,
    A: handler::Application<'w, 'd, ID, Native = Ordinary>,
    E: env::Spec<Wire = A::Wire>,
    A::Peer: handler::For<listener::Socket<E>>,
{
    let mut peer =
        <<listener::Captured<'w, 'd, ID, A, E> as Capture>::Scratch as Scratch<_, _, _>>::new(
            root.accept.mode.peer,
        );
    while turn.reborrow().maint().permit().is_some() {
        match installs::install(
            root.as_mut(),
            Readable(&mut peer, PhantomData),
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

struct Readable<'a, R, S, P, X>(&'a mut R, PhantomData<fn(S) -> (P, X)>);

impl<'d, ID: Identity, R: Scratch<S, P, X>, S, P, X> Offer<'d, ID> for Readable<'_, R, S, P, X> {
    type Native = Ordinary;
    type Socket = socket::raw::Accepted;
    type Bound<'p>
        = slot::Occupied<'p, setup::Owned<'d>>
    where
        'd: 'p;
    type Error = Errno;
    type Peer = P;
    type Invalid = X;
    fn take(
        self,
        source: &socket::raw::Listener<'d, ID>,
    ) -> accept::Offered<Self::Socket, P, Errno, X> {
        let fd = source.accept(self.0.output())?;
        Ok((fd, self.0.decode()))
    }

    fn bind<'p>(
        socket: socket::raw::Accepted,
        source: &socket::raw::Listener<'d, ID>,
        target: route::Target<'d, ID>,
        place: slot::Vacant<'p, setup::Owned<'d>>,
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
