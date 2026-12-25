use dope_sys::{
    kernel,
    socket::{self, addr, option},
    thread::{self, affinity},
};
use std::{num, os};

/// the calls that differ between systems, on macOS
pub enum Host {}

impl Host {
    /// removes the name of a stage file that was never linked
    pub fn abandon(file: os::fd::BorrowedFd<'_>) {
        use crate::sealed::calls::Path;
        use dope_sys::file::Near;
        if let Ok(path) = Path::of(file)
            && Near::ends(path.as_ref())
        {
            use dope_sys::file::Base;
            let _ = Base::Cwd.unlink(path.as_ref());
        }
    }

    /// a no-op: macOS gives all packets of a port to one socket
    pub const fn steer(
        _: os::fd::BorrowedFd<'_>,
        _: num::NonZeroU16,
        _: u8,
    ) -> Result<(), kernel::Error> {
        Ok(())
    }

    pub(crate) fn sigpipe(file: os::fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        use libc::SO_NOSIGPIPE;
        option::Kind::set(file, libc::SOL_SOCKET, SO_NOSIGPIPE, &[1])
    }
}

impl dope_sys::fd::Offer for Host {}

/// macOS reports how many threads run at once and pins none to a CPU
impl thread::Thread for Host {
    type Cpus = affinity::Cpus<16>;

    fn current() -> Result<Self::Cpus, affinity::Error> {
        use dope_sys::thread::affinity::Mask;
        use std::thread::available_parallelism;
        match available_parallelism() {
            Ok(count) => Ok(Self::Cpus::new(Mask::first(count))),
            Err(_unknown) => Err(affinity::Error::Query),
        }
    }

    fn bind(_: affinity::Cpu) -> Result<(), affinity::Error> {
        Ok(())
    }

    fn is_alone() -> bool {
        use crate::sealed::calls::threads;
        threads() == Some(1)
    }
}

impl addr::Source for Host {
    const NUL: bool = true;
}

impl socket::Prepare for Host {
    fn open(domain: socket::Domain, kind: socket::Kind) -> Result<os::fd::OwnedFd, socket::Create> {
        use dope_sys::Cloexec;
        use std::os::fd::AsFd as _;
        let file = domain.open(kind.raw(), 0).map_err(socket::Create::Socket)?;
        let own = file.as_fd();
        Cloexec::set(own).map_err(socket::Create::Cloexec)?;
        Self::sigpipe(own).map_err(socket::Create::Sigpipe)?;
        if kind == socket::Kind::Stream {
            option::Kind::inline(own).map_err(socket::Create::Inline)?;
        }
        Ok(file)
    }
}

const TCP_NOTSENT_LOWAT: libc::c_int = 0x201;

impl option::Source for Host {
    const IDLE: libc::c_int = libc::TCP_KEEPALIVE;
    const UNSENT: libc::c_int = TCP_NOTSENT_LOWAT;

    fn df(file: os::fd::BorrowedFd<'_>, ipv6: bool) -> Result<(), kernel::Error> {
        let (level, name) = if ipv6 {
            use libc::{IPPROTO_IPV6, IPV6_DONTFRAG};
            (IPPROTO_IPV6, IPV6_DONTFRAG)
        } else {
            use libc::{IP_DONTFRAG, IPPROTO_IP};
            (IPPROTO_IP, IP_DONTFRAG)
        };
        option::Kind::set(file, level, name, &[1])
    }

    fn room(file: os::fd::BorrowedFd<'_>, extent: num::NonZero<u16>) -> Result<(), kernel::Error> {
        use libc::SO_SNDBUF;
        let room = option::Kind::read(file, libc::SOL_SOCKET, SO_SNDBUF)?;
        let need = i32::from(extent.get());
        if room < need {
            option::Kind::set(file, libc::SOL_SOCKET, SO_SNDBUF, &[need])
        } else {
            Ok(())
        }
    }
}
