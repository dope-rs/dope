use dope_sys::ring::cqe::outcome::Returned;
use std::{
    borrow::Borrow,
    os::fd::{AsFd, BorrowedFd, OwnedFd},
};

use dope_sys::{
    Cloexec, Nonblock,
    io::{
        fd::Fd,
        file::metadata,
        socket::{Setup, Socket as _, addr, option::Source as _},
    },
    thread::Thread,
};
use o3::{base::num::Step, depot};

use crate::{
    Control, Errno, Fifo, Poll, accept, complete, error, fast, file, gso, kernel, num, option,
    permit, pipe, record, socket, sq, submit, types,
};

#[derive(Clone, Copy, Debug)]
pub struct Backend;

impl Backend {
    pub(crate) const FIXED_FILES: u32 = 1 << 20;
    pub(crate) const STATX: u32 = libc::STATX_TYPE | libc::STATX_SIZE;

    pub fn try_kind_len(
        output: impl Borrow<libc::statx>,
    ) -> Result<(file::Kind, file::Offset), metadata::Error> {
        let raw = output.borrow();
        if let Some(missing) = num::NonZero::new(Self::STATX & !raw.stx_mask) {
            return Err(metadata::Error::Missing(missing));
        }
        let size =
            file::Offset::new(raw.stx_size).ok_or(metadata::Error::Overflow(raw.stx_size))?;
        Ok((file::Kind::from_mode(raw.stx_mode.into()), size))
    }

    pub fn file_limit(soft: usize) -> usize {
        soft.min(Self::FIXED_FILES as usize).saturating_sub(1)
    }

    pub fn try_crc32() -> Result<bool, Errno> {
        Ok(match Self::crc32() {
            Some(enabled) => enabled,
            None => crate::system::ffi::has_crc32(),
        })
    }
}

impl accept::Source for Backend {
    type Failure<F: From<Errno>> = Errno;

    const MAX_IN_FLIGHT: num::NonZero<usize> = num::NonZero::<usize>::MAX;

    fn is_retryable(error: Errno) -> bool {
        error.is_block()
            || matches!(
                error.code().get(),
                libc::EINTR
                    | libc::ECONNABORTED
                    | libc::ENETDOWN
                    | libc::EPROTO
                    | libc::ENOPROTOOPT
                    | libc::EHOSTDOWN
                    | libc::ENONET
                    | libc::EHOSTUNREACH
                    | libc::EOPNOTSUPP
                    | libc::ENETUNREACH
            )
    }

    fn can_defer(error: Errno) -> bool {
        error.code().get() == libc::ENFILE
    }
}

impl gso::Source for Backend {
    type Mode = Control;
}

impl kernel::Source for Backend {
    type Install<S: Copy + Eq> = crate::Update;
    type Returned = Returned;
    type Unmap = kernel::Errno<error::Unmap>;
}

impl pipe::Pipe for Backend {
    fn open() -> Result<(OwnedFd, OwnedFd), pipe::Error> {
        crate::sealed::pipe(libc::O_CLOEXEC)
    }

    fn nonblocking() -> Result<(OwnedFd, OwnedFd), pipe::Error> {
        crate::sealed::pipe(libc::O_CLOEXEC | libc::O_NONBLOCK)
    }
}

impl permit::Source for Backend {
    type Queue<G: Step, I: depot::raw::Compact> = Fifo<G, I>;
}

impl file::File for Backend {
    type Options = types::OpenHow;
    type Metadata = libc::statx;
}

impl socket::Socket for Backend {
    const MAX_IOVECS: usize = libc::UIO_MAXIOV as usize;
    type Error = Errno;

    fn socket(domain: libc::c_int, kind: libc::c_int) -> Result<OwnedFd, Self::Error> {
        Self::try_open(domain, kind | libc::SOCK_CLOEXEC, 0)
    }

    fn pair() -> Result<(OwnedFd, OwnedFd), record::Error> {
        <Self as socket::Source>::try_pair(libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC)
    }
}

impl addr::Source for Backend {
    const UNIX_TERMINATED: bool = false;
    const UNIX_ABSTRACT: bool = true;

    fn header(domain: socket::Domain, _: addr::Socklen) -> [u8; 2] {
        (domain.raw() as u16).to_ne_bytes()
    }
}

impl option::Source for Backend {
    type Listening = Errno;

    const KEEP_IDLE: libc::c_int = libc::TCP_KEEPIDLE;
    const INHERIT_NODELAY: bool = true;
    const CHECK_EMPTY_TUNING: bool = false;

    fn dont_frag(file: BorrowedFd<'_>, ipv6: bool) -> Result<(), Errno> {
        let mode = libc::IP_PMTUDISC_DO;
        Self::set_option::<Errno>(file, libc::IPPROTO_IP, libc::IP_MTU_DISCOVER, &mode)?;
        if ipv6 {
            Self::set_option::<Errno>(file, libc::IPPROTO_IPV6, libc::IPV6_MTU_DISCOVER, &mode)?;
        }
        Ok(())
    }

    fn is_listening(file: BorrowedFd<'_>) -> Result<bool, Self::Listening> {
        let value = Self::get_option::<{ libc::SO_ACCEPTCONN }, Errno>(file)?;
        Ok(value != 0)
    }
}

impl socket::Prepare for Backend {
    type Handle = OwnedFd;
    type Fast = num::NonZero<i32>;

    fn fast_open(depth: Option<num::NonZero<i32>>) -> Result<Option<Self::Fast>, fast::Error> {
        Ok(depth)
    }

    fn open(domain: socket::Domain, kind: socket::Kind) -> Result<Self::Handle, socket::Create> {
        Self::socket(domain.raw(), kind.raw()).map_err(socket::Create::socket)
    }

    fn prepare(file: socket::Fresh<Self>) -> Result<Self::Handle, Setup> {
        Ok(file.into_fd())
    }

    fn adopt(file: OwnedFd) -> Result<Self::Handle, socket::Setup> {
        <Self as Fd>::update::<Cloexec>(file.as_fd()).map_err(Setup::cloexec)?;
        <Self as Fd>::remove::<Nonblock>(file.as_fd()).map_err(Setup::nonblock)?;
        Ok(file)
    }

    fn into_fd(handle: Self::Handle) -> OwnedFd {
        handle
    }

    fn set_fast(file: BorrowedFd<'_>, fast: Self::Fast) -> Result<(), Errno> {
        Self::set_option(file, libc::IPPROTO_TCP, libc::TCP_FASTOPEN, &fast.get())
    }
}

impl submit::Control for Backend {
    type Target = sq::Fixed;
    type Owned<T: complete::Token> = sq::Owned<T>;
    type Poll<'a, T: complete::Token> = Poll<'a, T>;

    fn nop<T: complete::Token>(complete: T) -> Self::Owned<T> {
        sq::Entry::new(sq::Entry::NOP, sq::Descriptor::File(-1)).user_data(complete)
    }

    fn close<T: complete::Token>(slot: Self::Target, complete: T) -> Self::Owned<T> {
        use crate::reactor::op::files;

        let mut entry = sq::Entry::new(files::CLOSE, sq::Descriptor::File(0));
        entry.fields().index = slot.encode();
        entry.user_data(complete)
    }

    fn shutdown<T: complete::Token>(slot: Self::Target, complete: T) -> Self::Owned<T> {
        use crate::reactor::op::sockets;

        sockets::shutdown(sq::Descriptor::Fixed(slot), socket::How::BOTH)
            .flags(sq::Flags::HARD_LINK | sq::Flags::SKIP_SUCCESS)
            .user_data(complete)
    }
}
