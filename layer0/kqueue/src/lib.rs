use std::{
    convert, iter, num,
    os::fd::{AsFd, BorrowedFd, OwnedFd},
};

use dope_sys::{
    Cloexec, Errno, Nonblock, engine,
    engine::admit,
    io::{
        self,
        fd::Fd as _,
        file::File,
        pipe,
        reactor::{
            complete::Observe,
            read, ready,
            ready::delivery::entry,
            ready::store::{Create, Layout, config},
        },
        request, socket,
        socket::{Setup, accept, addr, gso, option, option::fast, record, route},
    },
    kernel::{self, errno},
    table::{self, change, permit},
    thread::{Thread, affinity},
};
use o3::{base::num::Step, buffer::storage::provided::native, depot};

use crate::{
    file::Options,
    reactor::{State, Trace},
    sockets::Handle,
    store::permit::Queue,
};

type Slots<C> = <<C as entry::Context>::Reader as read::Context>::Slots;
type Key<C> = <<C as entry::Context>::Reader as read::Context>::Key;
type Slot<C> = <Slots<C> as change::raw::Slots>::Physical;

mod sockets;

pub mod file;

pub mod reactor;

pub mod output;

pub mod store;

#[derive(Debug)]
pub struct Backend;

/// Failure to query one socket's listening state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listening {
    Native(Errno),
    Length { actual: libc::socklen_t },
}

impl Backend {
    /// kqueue uses ordinary descriptors without a separate fixed-file registration limit.
    pub const REGISTERED_FILE_LIMIT: usize = usize::MAX;

    pub fn try_crc32() -> Result<bool, Errno> {
        Self::crc32().map_or_else(raw::crc32, Ok)
    }

    /// Fresh native descriptors need only the close-on-exec assignment.
    fn cloexec(file: BorrowedFd<'_>) -> Result<(), Cloexec> {
        Self::set_retry::<{ libc::F_SETFD }, Errno>(file, libc::FD_CLOEXEC).map_err(Cloexec::Set)
    }

    fn set_nonblock(file: BorrowedFd<'_>) -> Result<(), Setup> {
        Self::set_retry::<{ libc::F_SETFL }, Errno>(file, libc::O_NONBLOCK)
            .map_err(Nonblock::Set)
            .map_err(Setup::nonblock)
    }

    fn fresh(file: BorrowedFd<'_>) -> Result<(), Setup> {
        Self::cloexec(file).map_err(Setup::cloexec)?;
        Self::set_nonblock(file)
    }

    /// Suppresses `SIGPIPE` for one live socket end, retrying the interrupted
    /// assignment before surfacing its exact failure.
    fn nosigpipe(file: BorrowedFd<'_>) -> Result<(), Errno> {
        loop {
            match <Self as option::Source>::set_option::<Errno>(
                file,
                libc::SOL_SOCKET,
                libc::SO_NOSIGPIPE,
                &1i32,
            ) {
                Ok(()) => return Ok(()),
                Err(error) if error.is_intr() => continue,
                Err(error) => return Err(error),
            }
        }
    }
}

impl accept::Source for Backend {
    type Failure<F: From<Errno>> = F;

    const MAX_IN_FLIGHT: num::NonZero<usize> = num::NonZero::<usize>::MIN;

    fn is_retryable(error: Errno) -> bool {
        error.is_block() || matches!(error.code().get(), libc::EINTR | libc::ECONNABORTED)
    }

    fn can_defer(error: Errno) -> bool {
        matches!(error.code().get(), libc::EMFILE | libc::ENFILE)
    }
}

/// No native socket request or ordinary-descriptor batch is available.
#[derive(Clone, Copy)]
#[non_exhaustive]
pub enum Unsupported {}

impl<C: request::Context> accept::Owned<C> for Backend {
    fn accept_fd<const MULTI: bool>(_: &C::Target) -> Option<Unsupported> {
        None
    }
}

impl accept::Batch for Backend {
    type Select<Enabled, Disabled> = Disabled;
    type Permit = Unsupported;

    fn batch() -> Option<Unsupported> {
        None
    }

    fn accept(
        permit: Unsupported,
        _: BorrowedFd<'_>,
        _: addr::Output<'_>,
    ) -> Result<OwnedFd, Errno> {
        match permit {}
    }

    fn poll(permit: Unsupported, _: BorrowedFd<'_>) -> Unsupported {
        match permit {}
    }

    fn recv(permit: Unsupported, _: BorrowedFd<'_>) -> Unsupported {
        match permit {}
    }

    fn send_msg<'a>(
        permit: Unsupported,
        _: BorrowedFd<'a>,
        _: impl io::raw::Message<'a>,
    ) -> Unsupported {
        match permit {}
    }

    fn shutdown(permit: Unsupported, _: BorrowedFd<'_>) -> Unsupported {
        match permit {}
    }
}

impl<C: Layout> ready::Source<C> for Backend {
    const LAYOUT: () = State::<C>::LAYOUT;
}

impl<C: ready::Driver> engine::Source<C> for Backend {
    type Backend = reactor::Engine<C>;
}

impl<C, L> engine::Storage<C, L> for Backend {
    type Primary = Create;
    type Removed = convert::Infallible;
    type Cleanup = convert::Infallible;
    type Release = convert::Infallible;
}

impl engine::Removal for Backend {
    type Slot = convert::Infallible;
}

impl route::Source for Backend {
    type Storage = [u8; 0];
    type Install<'a> = convert::Infallible;
    type Ready = convert::Infallible;
    type Lease<'a> = sockets::Handle;

    const STORAGE: Self::Storage = [];

    fn try_prepare(
        _: &mut Self::Storage,
        plan: route::Plan,
    ) -> Result<(Self::Install<'_>, Self::Ready), route::Plan> {
        Err(plan)
    }

    fn lease<'a>(ready: &convert::Infallible, _: BorrowedFd<'a>) -> Self::Lease<'a> {
        match *ready {}
    }
}

impl gso::Source for Backend {
    type Mode = convert::Infallible;
}

impl<T: Copy + Eq, S: Copy + Eq, F: Copy + Eq> Observe<T, S, F> for Backend {
    type Observation = Trace<T, S, F>;
}

impl kernel::Source for Backend {
    type Install<S: Copy + Eq> = table::Install<S>;
    type Returned = convert::Infallible;
    type Unmap = convert::Infallible;
}

impl Thread for Backend {
    type Timer = convert::Infallible;
    type Receiver = raw::Receiver;
    type Cpus = iter::Empty<affinity::raw::Cpu>;

    fn current() -> Result<Self::Cpus, affinity::Error> {
        Err(affinity::Error::DiscoveryUnsupported)
    }

    fn bind(cpu: affinity::raw::Cpu) -> Result<(), affinity::Error> {
        Err(affinity::Error::BindingUnsupported { cpu })
    }
}

impl errno::Source for Backend {
    fn clear() {
        raw::clear_errno();
    }
}

impl pipe::Pipe for Backend {
    fn open() -> Result<(OwnedFd, OwnedFd), pipe::Error> {
        let (read, write) = raw::pipe()?;
        for (file, end) in [(&read, pipe::End::Read), (&write, pipe::End::Write)] {
            Self::cloexec(AsFd::as_fd(file))
                .map_err(|failure| pipe::Error::CloseOnExec { end, failure })?;
        }
        Ok((read, write))
    }

    /// Fresh ends have only received descriptor flags, not status flags.
    fn nonblocking() -> Result<(OwnedFd, OwnedFd), pipe::Error> {
        let pipe = <Self as pipe::Pipe>::open()?;
        for (file, end) in [(&pipe.0, pipe::End::Read), (&pipe.1, pipe::End::Write)] {
            Self::set_retry::<{ libc::F_SETFL }, Errno>(AsFd::as_fd(file), libc::O_NONBLOCK)
                .map_err(Nonblock::Set)
                .map_err(|failure| pipe::Error::Nonblocking { end, failure })?;
        }
        Ok(pipe)
    }
}

impl File for Backend {
    type Options = Options;
    type Metadata = raw::Metadata;
}

impl permit::Source for Backend {
    type Queue<G: Step, I: depot::raw::Compact> = Queue<G, I>;
}

impl socket::Socket for Backend {
    const MAX_IOVECS: usize = libc::IOV_MAX as usize;
    type Error = socket::Failure;

    fn socket(domain: libc::c_int, kind: libc::c_int) -> Result<OwnedFd, Self::Error> {
        let file = Self::try_open::<Self::Error>(domain, kind, 0)?;
        Backend::cloexec(file.as_fd()).map_err(Self::Error::from)?;
        Ok(file)
    }

    fn pair() -> Result<(OwnedFd, OwnedFd), record::Error> {
        let (left, right) = <Self as socket::raw::Source>::try_pair(libc::SOCK_STREAM)?;
        for (file, end) in [
            (left.as_fd(), record::End::Left),
            (right.as_fd(), record::End::Right),
        ] {
            Backend::cloexec(file).map_err(|error| record::Error::Cloexec { end, error })?;
            Backend::nosigpipe(file).map_err(|error| record::Error::Sigpipe { end, error })?;
        }
        Ok((left, right))
    }
}

impl option::Source for Backend {
    type Listening = Listening;

    const KEEP_IDLE: libc::c_int = libc::TCP_KEEPALIVE;
    const INHERIT_NODELAY: bool = false;
    const CHECK_EMPTY_TUNING: bool = true;

    fn dont_frag(file: BorrowedFd<'_>, ipv6: bool) -> Result<(), Errno> {
        let (level, option) = if ipv6 {
            (libc::IPPROTO_IPV6, libc::IPV6_DONTFRAG)
        } else {
            (libc::IPPROTO_IP, libc::IP_DONTFRAG)
        };
        Self::set_option(file, level, option, &1)
    }

    fn is_listening(file: BorrowedFd<'_>) -> Result<bool, Listening> {
        raw::is_listening(file)
    }
}

impl addr::Source for Backend {
    const UNIX_TERMINATED: bool = true;
    const UNIX_ABSTRACT: bool = false;

    fn header(domain: socket::Domain, len: addr::Socklen) -> [u8; 2] {
        [len.get() as u8, domain.raw() as u8]
    }
}

impl socket::Prepare for Backend {
    type Handle = Handle;
    type Fast = convert::Infallible;

    fn fast_open(depth: Option<num::NonZero<i32>>) -> Result<Option<Self::Fast>, fast::Error> {
        match depth {
            Some(depth) => Err(fast::Error(depth)),
            None => Ok(None),
        }
    }

    fn open(domain: socket::Domain, kind: socket::Kind) -> Result<Self::Handle, socket::Create> {
        let file = <Self as socket::Socket>::try_open::<Errno>(domain.raw(), kind.raw(), 0)
            .map_err(socket::Create::socket)?;
        Self::fresh(file.as_fd()).map_err(socket::Create::setup)?;
        Handle::prepare(file).map_err(socket::Create::setup)
    }

    fn prepare(file: socket::Fresh<Self>) -> Result<Self::Handle, Setup> {
        let fd = file.into_fd();
        Self::set_nonblock(fd.as_fd())?;
        Handle::prepare(fd)
    }

    fn adopt(file: OwnedFd) -> Result<Self::Handle, socket::Setup> {
        Self::update::<Cloexec>(file.as_fd()).map_err(Setup::cloexec)?;
        Self::update::<Nonblock>(file.as_fd()).map_err(Setup::nonblock)?;
        Handle::prepare(file)
    }

    fn into_fd(handle: Self::Handle) -> OwnedFd {
        handle.0
    }

    fn set_fast(_: BorrowedFd<'_>, fast: Self::Fast) -> Result<(), Errno> {
        match fast {}
    }
}

impl<C: request::Context> request::Source<C> for Backend {
    type Target = C::Target;

    fn target(slot: C::Target) -> C::Target {
        slot
    }
}

impl admit::Native for Backend {
    type Request<'a> = Unsupported;
    type Selection = native::raw::Index;
    type Permit = convert::Infallible;
    type Error<F> = F;
}

pub mod raw;
