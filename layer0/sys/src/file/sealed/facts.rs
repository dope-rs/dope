use crate::{file, kernel, ring, time};
use std::os::fd;

/// which file this is, under any name
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Identity {
    /// the two numbers of its disk
    pub device: [u32; 2],
    pub inode: u64,
}

/// what the system knows of a file
#[derive(Clone, Copy, Debug)]
pub struct Facts {
    pub kind: file::Kind,
    pub size: u64,
    /// when its bytes were changed last; before 1970 is 1970
    pub changed: time::Unix<time::Nanos>,
    /// who may do what with it, as `chmod` takes it
    pub mode: u32,
    pub links: u32,
    pub uid: u32,
    pub gid: u32,
    pub identity: Identity,
}

impl Facts {
    /// of a file that stands open
    pub fn read(file: fd::BorrowedFd<'_>) -> Result<Self, kernel::Error> {
        use libc::stat;
        use std::mem::MaybeUninit;
        let mut room = MaybeUninit::<stat>::uninit();
        // SAFETY: a live descriptor, and a record that a successful call fills
        let facts = unsafe {
            use crate::kernel::raw::Native;
            use libc::fstat;
            use std::os::fd::AsRawFd as _;
            Native::zero(fstat(file.as_raw_fd(), room.as_mut_ptr()))?;
            room.assume_init_ref()
        };
        Ok((&ring::raw::Stat::from(facts)).into())
    }
}

impl From<&ring::raw::Stat> for Facts {
    fn from(raw: &ring::raw::Stat) -> Self {
        use libc::mode_t;
        Self {
            kind: mode_t::from(raw.mode).into(),
            size: raw.size,
            changed: (raw.second, raw.nanos).into(),
            mode: u32::from(raw.mode) & 0o7777,
            links: raw.links,
            uid: raw.uid,
            gid: raw.gid,
            identity: Identity {
                device: raw.device,
                inode: raw.inode,
            },
        }
    }
}
