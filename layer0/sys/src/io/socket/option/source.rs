use std::{
    array, mem,
    num::NonZero,
    os::fd::{self, AsFd, BorrowedFd},
};

use crate::{
    Errno,
    io::{
        socket,
        socket::option::{Kind, Value},
    },
    kernel::errno,
};

/// Native socket option selection and access.
pub trait Source: errno::Source {
    type Listening;

    const KEEP_IDLE: libc::c_int;
    const NOSIGPIPE: Option<libc::c_int> = None;
    const INHERIT_NODELAY: bool;
    const CHECK_EMPTY_TUNING: bool;

    /// Makes closing this exclusively owned connection send a reset.
    fn reset<E: From<Errno>>(file: impl AsFd) -> Result<(), E> {
        const {
            assert!(size_of::<libc::linger>() == size_of::<[libc::c_int; 2]>());
            assert!(align_of::<libc::linger>() == align_of::<[libc::c_int; 2]>());
            assert!(mem::offset_of!(libc::linger, l_onoff) == 0);
            assert!(mem::offset_of!(libc::linger, l_linger) == size_of::<libc::c_int>());
        }
        socket::sealed::set_option::<Self, E, 2>(
            file.as_fd(),
            libc::SOL_SOCKET,
            libc::SO_LINGER,
            &[1, 0],
        )
    }

    /// Observes the socket type of one adopted descriptor.
    fn kind<E: From<Errno>>(file: BorrowedFd<'_>) -> Result<socket::Type, E> {
        Self::get_option::<{ libc::SO_TYPE }, E>(file).map(socket::Type)
    }

    /// Clears the pending socket error and returns its positive errno, if any.
    fn take_error(file: BorrowedFd<'_>) -> Result<Option<Errno>, Errno> {
        let error = socket::sealed::get_option::<Self, Errno, { libc::SO_ERROR }>(file)?;
        Ok(NonZero::new(error).map(Errno))
    }

    /// Whether one adopted descriptor is already listening.
    fn is_listening(file: BorrowedFd<'_>) -> Result<bool, Self::Listening>;

    /// Admits the requested address reuse on one socket.
    fn set_reuse<E: From<Errno>>(file: BorrowedFd<'_>, reuse: socket::Reuse) -> Result<(), E> {
        let option = match reuse {
            socket::Reuse::Address => libc::SO_REUSEADDR,
            socket::Reuse::Port => libc::SO_REUSEPORT,
        };
        Self::set_option(file, libc::SOL_SOCKET, option, &1)
    }

    fn dont_frag(file: BorrowedFd<'_>, ipv6: bool) -> Result<(), Errno>;

    fn send_room(_: BorrowedFd<'_>, _: NonZero<u16>) -> Result<(), Errno> {
        Ok(())
    }

    fn get_option<const OPTION: libc::c_int, E: From<Errno>>(
        file: BorrowedFd<'_>,
    ) -> Result<libc::c_int, E> {
        socket::sealed::get_option::<Self, E, OPTION>(file)
    }

    fn set_option<E: From<Errno>>(
        file: BorrowedFd<'_>,
        level: libc::c_int,
        option: libc::c_int,
        value: &libc::c_int,
    ) -> Result<(), E> {
        socket::sealed::set_option::<Self, E, 1>(file, level, option, array::from_ref(value))
    }

    fn option(kind: Kind) -> (libc::c_int, libc::c_int) {
        *kind.bit_index().get(
            &const {
                [
                    (libc::IPPROTO_TCP, libc::TCP_NODELAY),
                    (libc::SOL_SOCKET, libc::SO_KEEPALIVE),
                    (libc::SOL_SOCKET, libc::SO_RCVBUF),
                    (libc::SOL_SOCKET, libc::SO_SNDBUF),
                    (libc::IPPROTO_TCP, Self::KEEP_IDLE),
                    (libc::IPPROTO_TCP, libc::TCP_KEEPINTVL),
                    (libc::IPPROTO_TCP, libc::TCP_KEEPCNT),
                ]
            },
        )
    }

    fn get<E: From<Errno>>(fd: fd::BorrowedFd<'_>, kind: Kind) -> Result<libc::c_int, E> {
        let (level, name) = Self::option(kind);
        socket::sealed::read_option::<Self, E>(fd, level, name)
    }

    fn set(fd: fd::BorrowedFd<'_>, kind: Kind, value: &Value) -> Result<(), Errno> {
        let (level, name) = Self::option(kind);
        Self::set_option(fd, level, name, &value.raw())
    }
}
