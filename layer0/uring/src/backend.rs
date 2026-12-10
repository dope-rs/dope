use crate::driver;
use crate::reactor::op::sockets;
use dope_sys::engine::ring;
use std::os::fd::{AsFd, BorrowedFd, OwnedFd};

use dope_sys::{
    Cloexec, Nonblock,
    io::{
        fd::Fd,
        request,
        socket::{Setup, Socket as _, addr, option::Source as _},
    },
    thread::Thread,
};
use o3::{base::num::Step, buffer::storage::provided::native, depot};

use crate::{
    Borrowed, Context, Control, Encoded, Engine, Errno, Fifo, Infallible, Observe, Poll, Refused,
    Released, Removed, Resources, accept, admit, complete, engine, error, fast, file, gso, host,
    kernel, memory, num, option, permit, pipe, record, socket, sq, submit, types,
};

#[derive(Debug)]
pub struct Backend;

impl Backend {
    /// Linux io_uring's IORING_MAX_FIXED_FILES registration limit.
    pub const REGISTERED_FILE_LIMIT: usize = 1 << 20;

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

impl<C> accept::Owned<C> for Backend
where
    C: request::Context,
    Self: request::Source<C, Target = sq::Fixed>,
{
    fn accept_fd<const MULTI: bool>(listener: &sq::Fixed) -> Option<Borrowed<'_>> {
        Some(Borrowed::new(sockets::accept::<false, MULTI>(*listener)))
    }
}

impl<C: host::Context, L: memory::raw::Canary, const OPTIONS: usize> ring::Source<C, L, OPTIONS>
    for Backend
{
    type Token = Encoded<C>;
    type Tuning = driver::raw::Table<C::Key, OPTIONS>;
    const LAYOUT: () = {
        use crate::buffers::{
            probe::Canary,
            raw::{Context, Producer},
        };
        use std::mem;

        let word = mem::size_of::<usize>();
        assert!(mem::size_of::<Context<L>>() == 2 * word + mem::size_of::<L>());
        assert!(mem::size_of::<Producer<L>>() == 5 * word);
        assert!(
            mem::size_of::<Canary<L>>()
                == mem::size_of::<Context<L>>() + mem::size_of::<Producer<L>>()
        );
    };
}

impl<C: Context> engine::Source<C> for Backend {
    type Backend = Engine<C>;
}

impl<C, L> engine::Storage<C, L> for Backend
where
    C: host::Context,
    L: memory::raw::Canary,
{
    type Primary = Refused<Encoded<C>, L>;
    type Removed = Removed<Encoded<C>>;
    type Cleanup = Resources<Encoded<C>, L, Self::Primary>;
    type Release = Released<Encoded<C>, L, Self::Removed>;
}

impl engine::Removal for Backend {
    type Slot = <Self as submit::Control>::Target;
}

impl gso::Source for Backend {
    type Mode = Control;
}

impl kernel::Source for Backend {
    type Install<S: Copy + Eq> = crate::Update;
    type Returned = error::Returned;
    type Unmap = kernel::Errno<error::Unmap>;
}

impl pipe::Pipe for Backend {
    fn open() -> Result<(OwnedFd, OwnedFd), pipe::Error> {
        crate::raw::pipe(libc::O_CLOEXEC)
    }

    fn nonblocking() -> Result<(OwnedFd, OwnedFd), pipe::Error> {
        crate::raw::pipe(libc::O_CLOEXEC | libc::O_NONBLOCK)
    }
}

impl permit::Source for Backend {
    type Queue<G: Step, I: depot::raw::Compact> = Fifo<G, I>;
}

impl file::File for Backend {
    type Options = types::OpenHow;
    type Metadata = crate::raw::Metadata;
}

impl socket::Socket for Backend {
    const MAX_IOVECS: usize = libc::UIO_MAXIOV as usize;
    type Error = Errno;

    fn socket(domain: libc::c_int, kind: libc::c_int) -> Result<OwnedFd, Self::Error> {
        Self::try_open(domain, kind | libc::SOCK_CLOEXEC, 0)
    }

    fn pair() -> Result<(OwnedFd, OwnedFd), record::Error> {
        <Self as socket::raw::Source>::try_pair(libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC)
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
impl<T: Copy + Eq, S: Copy + Eq, F: Copy + Eq> Observe<T, S, F> for Backend {
    type Observation = crate::Observed<T>;
}

impl submit::Control for Backend {
    type Target = sq::Fixed;
    type Owned<T: complete::raw::Token> = sq::Owned<T>;
    type Poll<'a, T: complete::raw::Token> = Poll<'a, T>;

    fn nop<T: complete::raw::Token>(complete: T) -> Self::Owned<T> {
        sq::Entry::new(sq::Entry::NOP, sq::Descriptor::File(-1)).user_data(complete)
    }

    fn close<T: complete::raw::Token>(slot: Self::Target, complete: T) -> Self::Owned<T> {
        use crate::reactor::op::files;

        let mut entry = sq::Entry::new(files::CLOSE, sq::Descriptor::File(0));
        entry.fields().index = slot.encode();
        entry.user_data(complete)
    }

    fn shutdown<T: complete::raw::Token>(slot: Self::Target, complete: T) -> Self::Owned<T> {
        use crate::reactor::op::sockets;

        sockets::shutdown(sq::Descriptor::Fixed(slot), socket::How::BOTH)
            .flags(sq::Flags::HARD_LINK | sq::Flags::SKIP_SUCCESS)
            .user_data(complete)
    }
}

impl admit::Native for Backend {
    type Request<'a> = Borrowed<'a>;
    type Selection = native::raw::Index;
    type Permit = ();
    type Error<F> = Infallible;
}
