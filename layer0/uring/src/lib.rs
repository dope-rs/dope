mod backend;
use std::{
    mem,
    num::{self, NonZero},
    os::fd::{AsFd, BorrowedFd, OwnedFd},
};

pub use backend::Backend;
use dope_sys::{
    Errno,
    engine::{self, admit::Issued},
    io::{
        file::{self, metadata, watch::Event},
        pipe,
        reactor::{complete, complete::Observe, submit},
        socket::{self, accept, gso, option, option::fast, record},
    },
    kernel,
    memory::buffer,
    probe,
    probe::{Probe, receive, session},
    ring::{
        cqe::{
            flags::{Buffer, Flags},
            outcome::Outcome,
        },
        create, enter, map, prepare,
        prepare::inspect,
    },
    table::permit,
};
use o3::{base::marker::ThreadBound, buffer::storage, mem::Rejected};
use reactor::{
    register::Register,
    ring::{Ring, teardown::Resources, wait::Released},
    sq,
};

use crate::{
    driver::poll::Poll,
    reactor::{buffers::cleanup::Cleanup, cq, op, types},
    sealed::WatchPath,
    sockets::Control,
    system::Fifo,
};

pub mod bpf;
pub mod reactor;

mod driver;

mod error;
mod system;

mod sealed;
mod sockets;

#[repr(transparent)]
pub struct Metadata(mem::MaybeUninit<libc::statx>);

impl Metadata {
    pub const UNINIT: Self = Self(mem::MaybeUninit::uninit());
    const MASK: u32 = libc::STATX_TYPE | libc::STATX_SIZE;

    pub fn try_kind_len(
        issued: Issued<(), (), &Self>,
    ) -> Result<(file::Kind, file::Offset), metadata::Error> {
        Self::kind_len(sealed::completed(issued))
    }

    pub fn try_result(
        issued: Issued<(), (), &Self>,
    ) -> Result<(file::Kind, file::Offset, Option<metadata::Identity>), metadata::Error> {
        Self::decode(sealed::completed(issued))
    }

    pub fn decode(
        raw: &libc::statx,
    ) -> Result<(file::Kind, file::Offset, Option<metadata::Identity>), metadata::Error> {
        let (kind, len) = Self::kind_len(raw)?;
        let identity = (raw.stx_mask & libc::STATX_INO != 0).then(|| metadata::Identity {
            device: libc::makedev(raw.stx_dev_major, raw.stx_dev_minor),
            inode: raw.stx_ino,
        });
        Ok((kind, len, identity))
    }

    fn kind_len(raw: &libc::statx) -> Result<(file::Kind, file::Offset), metadata::Error> {
        if let Some(missing) = NonZero::new(Self::MASK & !raw.stx_mask) {
            return Err(metadata::Error::Missing(missing));
        }
        let size =
            file::Offset::new(raw.stx_size).ok_or(metadata::Error::Overflow(raw.stx_size))?;
        Ok((file::Kind::from_mode(raw.stx_mode.into()), size))
    }
}

const _: () = {
    assert!(mem::size_of::<Metadata>() == 256);
    assert!(mem::align_of::<Metadata>() == 8);
};

pub struct Stream {
    file: OwnedFd,
    state: State,
}

pub struct Cursor<'a> {
    file: BorrowedFd<'a>,
    state: &'a mut State,
}

type State = storage::raw::Names<
    { 32 * 1024 },
    { mem::offset_of!(libc::dirent64, d_reclen) },
    { mem::offset_of!(libc::dirent64, d_type) },
    { mem::offset_of!(libc::dirent64, d_name) },
>;

#[repr(transparent)]
pub struct Watch {
    file: OwnedFd,
    thread: ThreadBound,
}

impl Watch {
    /// Observes moved-in entries and invalidation of one fixed directory.
    pub fn try_new(path: &std::ffi::CStr) -> Result<Self, Errno> {
        sealed::register(WatchPath::Name(path))
    }
}

impl AsFd for Watch {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.file.as_fd()
    }
}

type Frames<'a> = storage::raw::Tagged<
    'a,
    { mem::offset_of!(libc::inotify_event, mask) },
    { mem::offset_of!(libc::inotify_event, len) },
    { size_of::<libc::inotify_event>() },
>;

pub struct Events<'a>(Frames<'a>);

impl<'a> Iterator for Events<'a> {
    type Item = Event<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (mask, name) = self.0.next()?;
        Some(match mask.get() & !libc::IN_ISDIR {
            libc::IN_MOVED_TO => Event::MovedIn(name),
            libc::IN_Q_OVERFLOW => Event::Overflow,
            _ => Event::Invalidated(mask),
        })
    }
}

type Observed<T> = complete::Parts<T, Outcome, Flags>;

const _: () = {
    assert!(mem::size_of::<Observed<u64>>() == 2 * mem::size_of::<u64>());
    assert!(mem::align_of::<Observed<u64>>() == mem::align_of::<u64>());
};

type BufferBuild<P> = Rejected<Cleanup, P>;

type Primary = create::Primary<
    create::Cause<kernel::Errno<error::Setup>, kernel::Errno<error::Map>>,
    kernel::Errno<error::Register<20>>,
    kernel::Errno<error::Register<22>>,
>;
type Fault<T> = create::Failure<map::Storage<kernel::Errno<error::Unmap>>, ProbeFault<T>>;

type Removed = probe::Removed<Probe, Update>;
type SetupError<'p, T, L, P> =
    engine::Rejected<'p, P, (Removed, sq::Fixed), Resources<T, L, P>, Released<T, L, Removed>>;
type Unsupported = inspect::Unsupported<op::Code, kernel::Errno<error::Register<8>>>;
type ProbeFault<T> = probe::Cause<Probe, Observed<T>, kernel::Errno<error::Enter>>;
type Setup =
    session::Primary<kernel::Errno<error::Register<22>>, kernel::Errno<error::Register<23>>>;
type Inspected<T, L> = session::Checked<
    Probe,
    Observed<T>,
    kernel::Errno<error::Enter>,
    Buffer,
    <<L as buffer::Receive>::Extent as buffer::Extent>::Length,
    <<L as buffer::Receive>::Extent as buffer::Extent>::Capacity,
    receive::Failure<cq::Capacity, cq::Length>,
>;

type PollError = enter::Poll<kernel::Errno<error::Enter>, kernel::Errno<error::Register<24>>>;

type Mapping = map::Map<kernel::Errno<error::Map>>;
type Unmap = map::Failure<kernel::Errno<error::Unmap>>;

type Admission = prepare::Rejection<
    kernel::Errno<error::Register<24>>,
    kernel::Errno<error::Register<13>>,
    kernel::Errno<error::Register<25>>,
>;

type Update = kernel::Errno<error::Register<6>>;
type Refused<T, L> = error::Primary<
    Probe,
    Observed<T>,
    <<L as buffer::Receive>::Extent as buffer::Extent>::Length,
    <<L as buffer::Receive>::Extent as buffer::Extent>::Capacity,
>;
