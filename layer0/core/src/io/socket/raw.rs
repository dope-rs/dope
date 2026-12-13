use std::os::fd::{self, AsFd, BorrowedFd, OwnedFd};

use dope_sys::{
    Errno, Nonblock,
    engine::admit,
    io::{
        fd::Fd as _,
        reactor::event::kind,
        request::Source,
        socket::{Prepare as _, Setup, accept::Batch, addr, option::Cursor as _},
    },
};
use o3::{
    base::{Either, marker::ThreadBound},
    mem::slot,
};

use crate::{
    Backend,
    driver::{
        self,
        life::native::Context,
        receive,
        result::SubmitError,
        retained::{arm, flight},
        route,
        schedule::ready::{self, Capacity, Target, wake::stream},
    },
    io::{
        fd::handles,
        socket::{self, Backlog, install, msg::Payload, option},
    },
};

type Permit = <Backend as Batch>::Permit;

pub(crate) struct Grant<A>(A);

impl<A> Grant<A> {
    pub(crate) fn into_inner(self) -> A {
        self.0
    }
}

fn submit<'a, 'd: 'a, Tag: route::Tag, C: kind::Flight>(
    driver: impl Into<driver::Sender<'a, 'd>>,
    slots: &flight::raw::Slots<'d, Tag>,
    target: route::Operation<'d, Tag, C>,
    request: Grant<<Backend as Batch>::Request<'_>>,
) -> Result<flight::Flight<'d, C>, SubmitError> {
    let (native, flight) = slots.admit(driver, target)?;
    admit::Retain::<Context>::submit(flight.issue(native, request));
    Ok(flight.into())
}

#[derive(Debug)]
pub enum BindError {
    Unsupported,
    Bind(install::Error),
}

#[derive(Debug)]
pub enum AcceptError {
    Ready(stream::Error),
    Io(Errno),
    Option(Errno),
    Cleanup { option: Errno, close: Errno },
}

impl From<install::Error> for BindError {
    fn from(error: install::Error) -> Self {
        Self::Bind(error)
    }
}

pub struct Accepted {
    fd: OwnedFd,
    permit: Permit,
    _thread: ThreadBound,
}

impl Accepted {
    pub fn close(self) -> Result<(), Errno> {
        Backend::close(self.fd)
    }
}

pub struct Stream<'d> {
    socket: Accepted,
    ready: stream::Lease<'d>,
}

impl AsFd for Stream<'_> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.socket.fd.as_fd()
    }
}

impl<'d> Stream<'d> {
    pub fn close(self) -> Result<(), Errno> {
        self.socket.close()
    }

    pub fn retire<B>(owner: slot::Occupied<'_, Self, B>) -> Result<(), Errno> {
        owner.into_inner().close()
    }

    pub fn try_root(&mut self) -> Result<Target<'d>, Capacity> {
        self.ready.try_root()
    }
}

pub struct Listener<'d, Tag: route::App> {
    fd: fd::OwnedFd,
    permit: Permit,
    range: stream::Range<'d, Tag>,
    options: Option<option::Plan>,
    _thread: ThreadBound,
}

impl<'d, Tag: route::App> Listener<'d, Tag> {
    pub fn bind<A: socket::Bind<P>, P>(
        range: stream::Range<'d, Tag>,
        addr: &A,
        depth: Backlog,
        policy: &P,
        mut options: option::Set,
    ) -> Result<(Self, A::Local), BindError> {
        let permit = Backend::batch().ok_or(BindError::Unsupported)?;
        let (handle, local, inherit) = install::listening(addr, depth, policy, &options)?;
        if inherit {
            options.clear_delay();
        }
        let fd = Backend::into_fd(handle.into_inner());
        Ok((Self::new(permit, fd, range, options)?, local))
    }

    pub fn from_bound<F: socket::Prepared>(
        range: stream::Range<'d, Tag>,
        listener: socket::Listener<F>,
        options: option::Set,
    ) -> Result<(Self, F::Local), BindError> {
        let permit = Backend::batch().ok_or(BindError::Unsupported)?;
        let (file, local) = listener.into_parts();
        Ok((Self::new(permit, file.into_fd(), range, options)?, local))
    }

    fn new(
        permit: Permit,
        fd: fd::OwnedFd,
        range: stream::Range<'d, Tag>,
        options: option::Set,
    ) -> Result<Self, install::Error> {
        Backend::update::<Nonblock>(fd::AsFd::as_fd(&fd))
            .map_err(Setup::nonblock)
            .map_err(install::Error::Setup)?;
        Ok(Self {
            fd,
            permit,
            range,
            options: options.prepare(),
            _thread: ThreadBound::NEW,
        })
    }

    /// # Safety
    /// Retain this listener until the poll completes or the driver is quiescent.
    pub unsafe fn arm(
        &self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, <Tag as route::Materialize<kind::Poll>>::With>,
        poll: arm::Arming<'_, 'd, <Tag as route::Materialize<kind::Poll>>::With>,
    ) -> arm::Submission
    where
        Tag: route::Materialize<kind::Poll>,
    {
        let request = Backend::poll(self.permit, self.fd.as_fd());
        let flight = submit(driver, slots, poll.state.operation(), Grant(request));
        poll.state.apply(flight)
    }

    pub fn try_accept(
        &self,
        target: route::Operation<'d, Tag>,
        peer: addr::Output<'_>,
    ) -> Result<Stream<'d>, AcceptError> {
        let (ready, socket) = self.range.try_accept(target, self, peer)?;
        Ok(Stream { socket, ready })
    }

    pub(crate) fn try_tuned(&self, peer: addr::Output<'_>) -> Result<Accepted, AcceptError> {
        let socket = self.accept(peer).map_err(AcceptError::Io)?;
        if let Err(option) = self.apply(&socket) {
            return Err(match socket.close() {
                Ok(()) => AcceptError::Option(option),
                Err(close) => AcceptError::Cleanup { option, close },
            });
        }
        Ok(socket)
    }

    pub fn accept(&self, peer: addr::Output<'_>) -> Result<Accepted, Errno> {
        Ok(Accepted {
            fd: Backend::accept(self.permit, self.fd.as_fd(), peer)?,
            permit: self.permit,
            _thread: ThreadBound::NEW,
        })
    }

    pub fn try_install<'p, B>(
        &self,
        socket: Accepted,
        target: route::Operation<'d, Tag>,
        place: slot::Vacant<'p, Stream<'d>, B>,
    ) -> Result<slot::Occupied<'p, Stream<'d>, B>, (stream::Error, Accepted)> {
        match stream::Lease::try_new(self.range, target) {
            Ok(ready) => Ok(place.insert(Stream { socket, ready })),
            Err(error) => Err((error, socket)),
        }
    }

    pub fn tune(&self, stream: &Stream<'d>) -> Result<(), Errno> {
        self.apply(&stream.socket)
    }

    fn apply(&self, socket: &Accepted) -> Result<(), Errno> {
        match &self.options {
            Some(plan) => plan.cursor().1.apply::<Backend>(socket.fd.as_fd()),
            None => Ok(()),
        }
    }

    pub fn close(self) -> Result<(), Errno> {
        Backend::close(self.fd)
    }
}

pub trait Endpoint<'d>: socket::Sealed {
    type Receiver: receive::Target<'d>;

    fn receiver(&self) -> Self::Receiver;

    /// # Safety
    /// Retain the descriptor through completion or quiescence.
    unsafe fn submit_recv<Tag: route::Tag + route::Select<kind::Recv>>(
        &self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Recv>, SubmitError>;

    /// # Safety
    /// Retain the descriptor through completion or quiescence.
    unsafe fn shutdown<Tag: route::Tag + route::Select<kind::Send>>(
        &self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError>;

    /// # Safety
    /// Retain the descriptor and message graph through completion or quiescence.
    unsafe fn submit_send<'r, Tag>(
        &self,
        driver: driver::Sender<'_, 'd>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
        input: impl Payload<'r>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError>
    where
        'd: 'r,
        Tag: route::Tag + route::Select<kind::Send>;
}

impl<'d> Endpoint<'d> for handles::Descriptor<'d> {
    type Receiver = ready::Handle<'d>;

    fn receiver(&self) -> Self::Receiver {
        self.driver().ready().handle(self.identity())
    }

    unsafe fn submit_recv<Tag: route::Tag + route::Select<kind::Recv>>(
        &self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Recv>, SubmitError> {
        slots.recv(driver, self, target)
    }

    unsafe fn shutdown<Tag: route::Tag + route::Select<kind::Send>>(
        &self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError> {
        slots.shutdown(driver, self, target)
    }

    unsafe fn submit_send<'r, Tag>(
        &self,
        driver: driver::Sender<'_, 'd>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
        input: impl Payload<'r>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError>
    where
        'd: 'r,
        Tag: route::Tag + route::Select<kind::Send>,
    {
        let (native, flight) = slots.admit(driver, target.operation::<kind::Send>())?;
        let slot = <Backend as Source<Context>>::target(self.slot());
        match input.prepare() {
            Either::Left(bytes) => {
                admit::Retain::<Context>::send(flight.issue(native, Grant((slot, bytes))))
            }
            Either::Right(msg) => {
                admit::Retain::<Context>::send_msg(flight.issue(native, Grant((slot, msg))))
            }
        }
        Ok(flight.into())
    }
}

impl<'d> Endpoint<'d> for Stream<'d> {
    type Receiver = stream::Target<'d>;

    fn receiver(&self) -> Self::Receiver {
        self.ready.target()
    }

    unsafe fn submit_recv<Tag: route::Tag + route::Select<kind::Recv>>(
        &self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Recv>, SubmitError> {
        let request = Backend::recv(self.socket.permit, self.socket.fd.as_fd());
        submit(driver, slots, target.operation(), Grant(request))
    }

    unsafe fn shutdown<Tag: route::Tag + route::Select<kind::Send>>(
        &self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError> {
        let request = Backend::shutdown(self.socket.permit, self.socket.fd.as_fd());
        submit(driver, slots, target.operation(), Grant(request))
    }

    unsafe fn submit_send<'r, Tag>(
        &self,
        driver: driver::Sender<'_, 'd>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
        input: impl Payload<'r>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError>
    where
        'd: 'r,
        Tag: route::Tag + route::Select<kind::Send>,
    {
        let (native, flight) = slots.admit(driver, target.operation::<kind::Send>())?;
        let fd = self.socket.fd.as_fd();
        let permit = self.socket.permit;
        match input.prepare() {
            Either::Left(bytes) => {
                admit::Retain::<Context>::send_fd(flight.issue(native, Grant((permit, fd, bytes))))
            }
            Either::Right(msg) => {
                let request = Backend::send_msg(permit, fd, msg);
                admit::Retain::<Context>::submit(flight.issue(native, Grant(request)));
            }
        }
        Ok(flight.into())
    }
}
