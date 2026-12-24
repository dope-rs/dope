use crate::{kernel, socket::option};
use std::{num, os::fd};

/// the socket options that differ between systems
pub trait Source {
    const IDLE: libc::c_int;
    const UNSENT: libc::c_int;

    fn df(file: fd::BorrowedFd<'_>, ipv6: bool) -> Result<(), kernel::Error>;

    fn room(_: fd::BorrowedFd<'_>, _: num::NonZero<u16>) -> Result<(), kernel::Error> {
        Ok(())
    }

    fn all(file: fd::BorrowedFd<'_>, values: &option::Values) -> Result<(), kernel::Error> {
        use crate::socket::option::Kind;
        use libc::IPPROTO_TCP;
        let tcp = |name, value| Kind::set(file, IPPROTO_TCP, name, &[value]);
        if values.unsent.is_some() {
            use libc::TCP_NODELAY;
            tcp(TCP_NODELAY, 1)?;
        }
        if let Some([idle, again]) = values.alive {
            use libc::{SO_KEEPALIVE, SOL_SOCKET, TCP_KEEPCNT, TCP_KEEPINTVL};
            Kind::set(file, SOL_SOCKET, SO_KEEPALIVE, &[1])?;
            tcp(Self::IDLE, idle)?;
            tcp(TCP_KEEPINTVL, again)?;
            tcp(TCP_KEEPCNT, 3)?;
        }
        match values.unsent {
            Some(bytes) => tcp(Self::UNSENT, bytes),
            None => Ok(()),
        }
    }
}
