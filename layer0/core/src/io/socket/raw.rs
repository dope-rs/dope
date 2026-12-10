use std::{
    mem::MaybeUninit,
    net,
    os::fd::{self, AsFd, BorrowedFd, OwnedFd},
    ptr,
};

use dope_sys::{
    Errno, Nonblock,
    engine::admit,
    io::{
        fd::Fd as _,
        reactor::event::kind,
        socket::{Kind, Prepare as _, Setup, accept::Batch, addr, option::Cursor as _},
    },
};
use o3::{base::marker::ThreadBound, mem::slot};

use crate::{
    Backend, Engine,
    driver::{
        self,
        life::native::host::Host,
        receive,
        result::SubmitError,
        retained::{arm, flight},
        route,
        schedule::ready::{self, Capacity, Target, wake::stream},
    },
    io::{
        fd::handles,
        socket::{self, Backlog, Config, install, msg, option},
        transfer,
    },
};

type Permit = <Backend as Batch>::Permit;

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

/// The exact outstanding byte count and its native send flight.
#[must_use]
pub struct Submitted<'d> {
    pub remaining: transfer::NonZero,
    pub flight: flight::Flight<'d, kind::Send>,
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
        Self::retire(slot::raw::Vacant::new(&mut MaybeUninit::uninit()).insert(self))
    }

    pub fn retire(owner: slot::Occupied<'_, Self>) -> Result<(), Errno> {
        let place = owner.into_uninit().get_mut().as_mut_ptr();
        // SAFETY: the occupied stream transfers both field destructors exactly once.
        unsafe {
            let result = (&raw mut (*place).socket).read().close();
            ptr::drop_in_place(&raw mut (*place).ready);
            result
        }
    }

    pub fn try_root(&mut self) -> Result<Target<'d>, Capacity> {
        self.ready.try_root()
    }

    pub fn try_root_in(&mut self, place: &mut MaybeUninit<Target<'d>>) -> Result<(), Capacity> {
        self.ready.try_root_in(place)
    }

    unsafe fn push<'r, const NONEMPTY: bool>(
        &self,
        fd: BorrowedFd<'r>,
        input: transfer::View<'r, NONEMPTY>,
        native: <Engine as admit::Admit<Host>>::Admission<'_>,
        flight: flight::Reserved<'d, kind::Send>,
    ) -> flight::Flight<'d, kind::Send> {
        // SAFETY: the submission owner retains this descriptor and input.
        unsafe {
            admit::raw::Retain::<Host>::send_fd(
                native,
                self.socket.permit,
                fd,
                input.into_prefix(),
                flight::Echo::from(&flight),
            )
        };
        flight.into()
    }
}

pub struct Listener<'d, Tag: route::App> {
    fd: fd::OwnedFd,
    addr: net::SocketAddr,
    permit: Permit,
    range: stream::Range<'d, Tag>,
    options: Option<option::Plan>,
    _thread: ThreadBound,
}

impl<'d, Tag: route::App> Listener<'d, Tag> {
    pub fn bind(
        range: stream::Range<'d, Tag>,
        addr: net::SocketAddr,
        depth: Backlog,
        config: &Config,
        mut options: option::Set,
    ) -> Result<Self, BindError> {
        let permit = Backend::batch().ok_or(BindError::Unsupported)?;
        let handle = install::bind(addr, Kind::Stream, config)?;
        if install::listen(&handle, depth, &options)? {
            options.clear_delay();
        }
        let addr = install::local_addr(&handle)?;
        let fd = Backend::into_fd(handle.into_inner());
        Self::new(permit, fd, addr, range, options).map_err(BindError::from)
    }

    pub fn from_bound(
        range: stream::Range<'d, Tag>,
        listener: socket::Listener,
        options: option::Set,
    ) -> Result<Self, BindError> {
        let permit = Backend::batch().ok_or(BindError::Unsupported)?;
        let (file, addr) = listener.into_parts();
        Self::new(permit, file.into_fd(), addr, range, options).map_err(BindError::from)
    }

    fn new(
        permit: Permit,
        fd: fd::OwnedFd,
        addr: net::SocketAddr,
        range: stream::Range<'d, Tag>,
        options: option::Set,
    ) -> Result<Self, install::Error> {
        Backend::update::<Nonblock>(fd::AsFd::as_fd(&fd))
            .map_err(Setup::nonblock)
            .map_err(install::Error::Setup)?;
        Ok(Self {
            fd,
            addr,
            permit,
            range,
            options: options.prepare(),
            _thread: ThreadBound::NEW,
        })
    }

    pub const fn local_addr(&self) -> net::SocketAddr {
        self.addr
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
        let request = flight::Submission::bind(request, poll.state.operation());
        // SAFETY: the caller retains this listener through native retirement.
        let flight = unsafe { slots.try_submit(driver, request) };
        poll.state.apply(flight)
    }

    pub fn try_accept(
        &self,
        target: route::Operation<'d, Tag>,
        peer: addr::Output<'_>,
    ) -> Result<Stream<'d>, AcceptError> {
        let vacant = self.range.admit(target).map_err(AcceptError::Ready)?;
        let socket = self.accept(peer).map_err(AcceptError::Io)?;
        if let Err(option) = self.apply(&socket) {
            return Err(match socket.close() {
                Ok(()) => AcceptError::Option(option),
                Err(close) => AcceptError::Cleanup { option, close },
            });
        }
        // SAFETY: native accept and tuning cannot access the admitted row.
        let ready = unsafe { vacant.publish() };
        Ok(Stream { socket, ready })
    }

    pub fn accept(&self, peer: addr::Output<'_>) -> Result<Accepted, Errno> {
        Ok(Accepted {
            fd: Backend::accept(self.permit, self.fd.as_fd(), peer)?,
            permit: self.permit,
            _thread: ThreadBound::NEW,
        })
    }

    pub fn try_install<'p>(
        &self,
        socket: Accepted,
        target: route::Operation<'d, Tag>,
        place: &'p mut MaybeUninit<Stream<'d>>,
    ) -> Result<slot::Occupied<'p, Stream<'d>>, (stream::Error, Accepted)> {
        match stream::Lease::try_new(self.range, target) {
            Ok(ready) => Ok(slot::raw::Vacant::new(place).insert(Stream { socket, ready })),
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

/// # Safety
/// Each submission publishes only the supplied descriptor, target and payload.
pub unsafe trait Endpoint<'d> {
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
    /// Retain the descriptor and bytes through completion or quiescence.
    unsafe fn submit_send<'r, Tag, const NONEMPTY: bool>(
        &'r self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
        bytes: transfer::View<'r, NONEMPTY>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError>
    where
        'd: 'r,
        Tag: route::Tag + route::Select<kind::Send>;

    /// # Safety
    /// Retain the descriptor and message graph through completion or quiescence.
    unsafe fn submit_msg<'r, Tag>(
        &'r self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
        msg: msg::Message<'r>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError>
    where
        'd: 'r,
        Tag: route::Tag + route::Select<kind::Send>;
}

// SAFETY: all operations use this fixed descriptor and preserve the supplied input.
unsafe impl<'d> Endpoint<'d> for handles::Descriptor<'d> {
    type Receiver = ready::Handle<'d>;

    fn receiver(&self) -> Self::Receiver {
        self.ready_handle()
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
        let (native, reserved) = slots.admit(driver, target.operation::<kind::Send>())?;
        admit::Guard::<Host>::shutdown(native, self.slot(), flight::Echo::from(&reserved));
        Ok(reserved.into())
    }

    unsafe fn submit_send<'r, Tag, const NONEMPTY: bool>(
        &'r self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
        bytes: transfer::View<'r, NONEMPTY>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError>
    where
        'd: 'r,
        Tag: route::Tag + route::Select<kind::Send>,
    {
        // SAFETY: the caller retains this descriptor and the immutable input.
        unsafe { slots.try_send(driver, self, bytes, target) }
    }

    unsafe fn submit_msg<'r, Tag>(
        &'r self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
        msg: msg::Message<'r>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError>
    where
        'd: 'r,
        Tag: route::Tag + route::Select<kind::Send>,
    {
        // SAFETY: the caller retains this descriptor and the immutable message graph.
        unsafe { slots.try_send_msg(driver, self, msg, target) }
    }
}

// SAFETY: all operations use this owned descriptor and preserve the supplied input.
unsafe impl<'d> Endpoint<'d> for Stream<'d> {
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
        // SAFETY: the caller retains the owned descriptor through retirement.
        unsafe {
            slots.try_submit(
                driver,
                flight::Submission::bind(request, target.operation()),
            )
        }
    }

    unsafe fn shutdown<Tag: route::Tag + route::Select<kind::Send>>(
        &self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError> {
        let request = Backend::shutdown(self.socket.permit, self.socket.fd.as_fd());
        // SAFETY: the caller retains the owned descriptor through retirement.
        unsafe {
            slots.try_submit(
                driver,
                flight::Submission::bind(request, target.operation()),
            )
        }
    }

    unsafe fn submit_send<'r, Tag, const NONEMPTY: bool>(
        &'r self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
        bytes: transfer::View<'r, NONEMPTY>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError>
    where
        'd: 'r,
        Tag: route::Tag + route::Select<kind::Send>,
    {
        let (native, flight) = slots.admit(driver, target.operation::<kind::Send>())?;
        // SAFETY: the caller retains this process descriptor and the immutable input.
        Ok(unsafe { self.push(self.socket.fd.as_fd(), bytes, native, flight) })
    }

    unsafe fn submit_msg<'r, Tag>(
        &'r self,
        driver: &mut driver::Local<'d>,
        slots: &flight::raw::Slots<'d, Tag>,
        target: route::Target<'d, Tag>,
        msg: msg::Message<'r>,
    ) -> Result<flight::Flight<'d, kind::Send>, SubmitError>
    where
        'd: 'r,
        Tag: route::Tag + route::Select<kind::Send>,
    {
        let request = Backend::send_msg(self.socket.permit, self.socket.fd.as_fd(), msg);
        // SAFETY: the caller retains this descriptor and the immutable message graph.
        unsafe {
            slots.try_submit(
                driver,
                flight::Submission::bind(request, target.operation()),
            )
        }
    }
}
