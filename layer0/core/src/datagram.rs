use crate::socket::install;
use std::{
    net, num,
    os::fd::{self, AsFd as _},
};

/// the largest UDP payload over IPv4
const IPV4: num::NonZeroU16 = num::NonZeroU16::MIN.saturating_add(65_506);
/// the largest UDP payload over IPv6
const IPV6: num::NonZeroU16 = num::NonZeroU16::MIN.saturating_add(65_526);

/// one address shared by `count` workers; a packet goes to the worker its connection ID names
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Quic {
    pub count: num::NonZeroU16,
    /// bytes that a relay puts before the packet
    pub ahead: u8,
}

impl Quic {
    /// a socket for each worker, or one for the first alone where the kernel steers no packet
    pub fn bind(
        self,
        address: net::SocketAddr,
    ) -> Result<(Vec<fd::OwnedFd>, net::SocketAddr), install::Error> {
        use dope_sys::socket::Prepare as _;
        let Self { mut count, ahead } = self;
        if !native::Host::STEERS {
            count = num::NonZeroU16::MIN;
        }
        let mut files = Vec::with_capacity(count.get().into());
        let mut local = address;
        for number in 0..count.get() {
            use crate::socket::{Patience, bind};
            use dope_sys::socket::addr::Internet;
            let target = Internet::from(&local);
            let file = open(target.domain())?;
            let fd = file.as_fd();
            if count.get() > 1 {
                use crate::socket::enable;
                enable::<true>(fd)?;
                if number == 0 {
                    native::Host::steer(fd, count, ahead).map_err(|cause| {
                        install::Error::syscall(crate::socket::Op::Steer, cause)
                    })?;
                }
            }
            let patience = Patience::new();
            while let Err(cause) = bind(fd, target.as_addr()) {
                if number != 0 {
                    return Err(cause);
                }
                patience.wait(cause)?;
            }
            if number == 0 {
                use crate::socket;
                local = socket::local(fd)?;
            }
            files.push(file);
        }
        Ok((files, local))
    }
}

/// room for packets that arrive while the worker is busy
fn widen(file: fd::BorrowedFd<'_>) -> Result<(), install::Error> {
    use dope_sys::socket::option::Kind;
    use libc::{SO_RCVBUF, SOL_SOCKET, c_int};
    const ROOM: c_int = 4 << 20;
    Kind::set(file, SOL_SOCKET, SO_RCVBUF, &[ROOM])
        .map_err(|cause| install::Error::syscall(crate::socket::Op::Receive, cause))
}

/// a socket whose packets are never fragmented
fn open(domain: dope_sys::socket::Domain) -> Result<fd::OwnedFd, install::Error> {
    use crate::socket;
    use dope_sys::socket::{Kind, option::Source as _};
    let file = socket::open(domain, Kind::Dgram)?;
    widen(file.as_fd())?;
    let (ipv6, room) = match domain {
        dope_sys::socket::Domain::Inet6 => (true, IPV6),
        _ => (false, IPV4),
    };
    native::Host::df(file.as_fd(), ipv6)
        .map_err(|cause| install::Error::syscall(crate::socket::Op::Df, cause))?;
    native::Host::room(file.as_fd(), room)
        .map_err(|cause| install::Error::syscall(crate::socket::Op::Send, cause))?;
    Ok(file)
}
