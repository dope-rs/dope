use crate::kernel;
use std::os;

/// which file this is, under any name
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Identity {
    pub device: u64,
    pub inode: u64,
}

/// what the kernel reports of an open file
#[derive(Clone, Copy, Debug)]
pub struct Status {
    pub kind: crate::fd::Kind,
    pub mode: libc::mode_t,
    pub uid: libc::uid_t,
    pub gid: libc::gid_t,
    pub size: libc::off_t,
    pub identity: Identity,
}

impl Status {
    pub fn read(file: os::fd::BorrowedFd<'_>) -> Result<Self, kernel::Error> {
        use libc::stat;
        use std::{mem::MaybeUninit, os::fd::AsRawFd as _};
        let mut output = MaybeUninit::<stat>::uninit();
        // SAFETY: a live descriptor, and a record that a successful call fills
        let raw = unsafe {
            use crate::kernel::raw::Native;
            use libc::fstat;
            Native::zero(fstat(file.as_raw_fd(), output.as_mut_ptr()))?;
            output.assume_init_ref()
        };
        Ok(Self {
            kind: raw.st_mode.into(),
            mode: raw.st_mode,
            uid: raw.st_uid,
            gid: raw.st_gid,
            size: raw.st_size,
            identity: Identity {
                device: raw.st_dev as _,
                inode: raw.st_ino as _,
            },
        })
    }
}
