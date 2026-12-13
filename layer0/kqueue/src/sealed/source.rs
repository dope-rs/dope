use std::{
    mem::{self, MaybeUninit},
    num,
    os::fd::{AsRawFd as _, BorrowedFd},
};

use dope_sys::{
    Errno,
    io::socket::option,
    kernel::{self, errno},
};

use crate::{Backend, Listening};

impl errno::Source for Backend {
    fn clear() {
        unsafe { libc::__error().write(0) }
    }
}

impl option::Source for Backend {
    type Listening = Listening;

    const NOSIGPIPE: Option<libc::c_int> = Some(libc::SO_NOSIGPIPE);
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

    fn send_room(file: BorrowedFd<'_>, extent: num::NonZero<u16>) -> Result<(), Errno> {
        let room = Self::get_option::<{ libc::SO_SNDBUF }, Errno>(file)?;
        let need = i32::from(extent.get());
        if room < need {
            Self::set_option(file, libc::SOL_SOCKET, libc::SO_SNDBUF, &need)
        } else {
            Ok(())
        }
    }

    fn is_listening(file: BorrowedFd<'_>) -> Result<bool, Listening> {
        const LISTEN: u8 = 1;
        let mut info = MaybeUninit::<libc::tcp_connection_info>::uninit();
        let capacity = size_of_val(&info) as libc::socklen_t;
        let mut len = capacity;
        // SAFETY: getsockopt has exclusive access to the full native record and sets len on success.
        unsafe {
            let status = libc::getsockopt(
                file.as_raw_fd(),
                libc::IPPROTO_TCP,
                libc::TCP_CONNECTION_INFO,
                info.as_mut_ptr().cast(),
                &mut len,
            );
            kernel::raw::Status::new(status).try_zero::<Backend, Errno>()
        }
        .map_err(Listening::Native)?;
        if len <= mem::offset_of!(libc::tcp_connection_info, tcpi_state) as libc::socklen_t
            || len > capacity
        {
            return Err(Listening::Length { actual: len });
        }
        // SAFETY: the reported initialized prefix covers this one-byte state field.
        Ok(unsafe { (&raw const (*info.as_ptr()).tcpi_state).read() } == LISTEN)
    }
}
