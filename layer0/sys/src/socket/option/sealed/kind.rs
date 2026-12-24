use crate::kernel;
use std::os::fd::{self, AsRawFd as _};

/// reads and sets integer socket options
pub enum Kind {}

impl Kind {
    pub fn set<const N: usize>(
        file: fd::BorrowedFd<'_>,
        level: libc::c_int,
        name: libc::c_int,
        value: &[libc::c_int; N],
    ) -> Result<(), kernel::Error> {
        const { assert!(matches!(N, 1 | 2)) };
        // SAFETY: complete initialized input borrowed through return
        kernel::raw::Native::zero(unsafe {
            use libc::setsockopt;
            let (value, size) = (value.as_ptr().cast(), size_of_val(value));
            setsockopt(
                file.as_raw_fd(),
                level,
                name,
                value,
                size as libc::socklen_t,
            )
        })
    }

    pub fn read(
        file: fd::BorrowedFd<'_>,
        level: libc::c_int,
        name: libc::c_int,
    ) -> Result<libc::c_int, kernel::Error> {
        let mut value = 0;
        let mut len = size_of_val(&value) as libc::socklen_t;
        // SAFETY: exclusive native integer output with its size
        kernel::raw::Native::zero(unsafe {
            use libc::getsockopt;
            let value = (&raw mut value).cast();
            getsockopt(file.as_raw_fd(), level, name, value, &mut len)
        })?;
        if len as usize != size_of_val(&value) {
            kernel::raw::Native::invalid(format_args!("socket option {name} length {len}"));
        }
        Ok(value)
    }

    /// makes a close send a reset
    pub fn reset(file: impl fd::AsFd) -> Result<(), kernel::Error> {
        use libc::SO_LINGER;
        const {
            use libc::linger;
            use std::mem::offset_of;
            assert!(size_of::<linger>() == size_of::<[libc::c_int; 2]>());
            assert!(align_of::<linger>() == align_of::<[libc::c_int; 2]>());
            assert!(offset_of!(linger, l_onoff) == 0);
            assert!(offset_of!(linger, l_linger) == size_of::<libc::c_int>());
        }
        Self::set(file.as_fd(), libc::SOL_SOCKET, SO_LINGER, &[1, 0])
    }

    pub fn inline(file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        use libc::SO_OOBINLINE;
        Self::set(file, libc::SOL_SOCKET, SO_OOBINLINE, &[1])
    }

    pub fn reuse<const PORT: bool>(file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        let name = if PORT {
            use libc::SO_REUSEPORT;
            SO_REUSEPORT
        } else {
            use libc::SO_REUSEADDR;
            SO_REUSEADDR
        };
        Self::set(file, libc::SOL_SOCKET, name, &[1])
    }
}
