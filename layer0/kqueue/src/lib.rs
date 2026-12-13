use std::{
    convert, iter,
    mem::MaybeUninit,
    num,
    os::fd::{AsFd, BorrowedFd, OwnedFd},
};

use dope_sys::{
    Cloexec, Errno, Nonblock,
    engine::admit::Issued,
    io::{
        fd::Fd as _,
        file::{File, Kind, Offset, metadata},
        pipe, request, socket,
        socket::{Setup, accept, addr, gso, msg, option, option::fast, record, route},
    },
    kernel,
    ring::cqe::outcome::Returned,
    table::{Install, permit},
    thread::{Thread, affinity},
};
use o3::{base::num::Step, depot};

use crate::{
    file::Options,
    ring::{Slot, sealed::slots::Slots},
    sockets::Handle,
    store::permit::Queue,
    table::change,
};

mod sealed;
mod sockets;

pub mod file;

pub mod reactor;

pub mod ring;

pub mod output;

pub mod store;
pub mod table;

#[derive(Clone, Copy, Debug)]
pub struct Backend;

#[repr(transparent)]
pub struct Metadata(MaybeUninit<metadata::Metadata>);

impl Metadata {
    pub const UNINIT: Self = Self(MaybeUninit::uninit());

    pub fn try_kind_len(issued: Issued<(), (), &Self>) -> Result<(Kind, Offset), metadata::Error> {
        Self::kind_len(sealed::completed(issued))
    }

    pub fn try_result(
        issued: Issued<(), (), &Self>,
    ) -> Result<(Kind, Offset, Option<metadata::Identity>), metadata::Error> {
        let value = sealed::completed(issued);
        let (kind, len) = Self::kind_len(value)?;
        Ok((kind, len, Some(value.identity())))
    }

    fn kind_len(value: &metadata::Metadata) -> Result<(Kind, Offset), metadata::Error> {
        let size = value.size();
        let len = Offset::new(size as u64).ok_or(metadata::Error::Negative(size))?;
        Ok((value.kind(), len))
    }
}

/// Failure to query one socket's listening state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Listening {
    Native(Errno),
    Length { actual: libc::socklen_t },
}

impl Backend {
    /// The slot table bounds ordinary descriptors before the process file limit applies.
    pub const REGISTERED_FILE_LIMIT: usize = <Slots as change::Slots>::MAX;

    pub fn try_crc32() -> Result<bool, Errno> {
        Self::crc32().map_or_else(sealed::crc32, Ok)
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
    type Failure<F: From<Errno>> = Errno;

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

impl accept::Batch for Backend {
    type Request<'a> = Unsupported;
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

    fn send_msg<'a>(permit: Unsupported, _: BorrowedFd<'a>, _: msg::Message<'a>) -> Unsupported {
        match permit {}
    }

    fn shutdown(permit: Unsupported, _: BorrowedFd<'_>) -> Unsupported {
        match permit {}
    }
}

impl route::Source for Backend {
    type Storage = [u8; 0];
    type Install<'a> = convert::Infallible;
    type Lease<'a> = sockets::Handle;

    const STORAGE: Self::Storage = [];

    fn try_prepare(
        _: &mut Self::Storage,
        plan: route::Plan,
    ) -> Result<Self::Install<'_>, route::Plan> {
        Err(plan)
    }

    fn try_lease(socket: BorrowedFd<'_>) -> Result<Self::Lease<'_>, Errno> {
        Self::duplicate(socket).map(Handle)
    }
}

impl gso::Source for Backend {
    type Mode = convert::Infallible;
}

impl kernel::Source for Backend {
    type Install<S: Copy + Eq> = Install<S>;
    type Returned = Returned;
    type Unmap = convert::Infallible;
}

impl Thread for Backend {
    type Timer = convert::Infallible;
    type Receiver = sealed::Receiver;
    type Cpus = iter::Empty<affinity::Cpu>;

    fn current() -> Result<Self::Cpus, affinity::Error> {
        Err(affinity::Error::DiscoveryUnsupported)
    }

    fn bind(cpu: affinity::Cpu) -> Result<(), affinity::Error> {
        Err(affinity::Error::BindingUnsupported { cpu })
    }
}

impl pipe::Pipe for Backend {
    fn open() -> Result<(OwnedFd, OwnedFd), pipe::Error> {
        let (read, write) = sealed::pipe()?;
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
    type Metadata = Metadata;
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
        let (left, right) = <Self as socket::Source>::try_pair(libc::SOCK_STREAM)?;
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
    type Target = Slot;
}
