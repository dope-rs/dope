use dope_sys::{file::watch, kernel};
use std::{
    mem, num,
    os::fd::{self, AsFd as _, AsRawFd as _},
};

const HEAD: usize = size_of::<libc::inotify_event>();
const NAMES: u32 = libc::IN_MOVED_TO
    | libc::IN_CREATE
    | libc::IN_DELETE
    | libc::IN_MOVED_FROM
    | libc::IN_MODIFY
    | libc::IN_CLOSE_WRITE
    | libc::IN_ATTRIB;

/// filesystems that only this machine changes: ext4, xfs, btrfs, tmpfs, overlay, f2fs, zfs, bcachefs
const OURS: [u32; 8] = [
    0xef53,
    0x5846_5342,
    0x9123_683e,
    0x0102_1994,
    0x794c_7630,
    0xf2f5_2010,
    0x2fc1_2fc1,
    0xca45_1a4e,
];

/// an inotify watcher for many directories; closing it is slow, so it lives as long as its worker
pub struct Watch(fd::OwnedFd);

/// the changes in the order the kernel reported them
pub struct Changes<'a>(&'a [[u8; HEAD]]);

impl Watch {
    pub fn new() -> Result<Self, watch::Error> {
        // SAFETY: a fresh descriptor
        let file = unsafe {
            use libc::{IN_CLOEXEC, IN_NONBLOCK, inotify_init1};
            kernel::raw::Native::owned(inotify_init1(IN_NONBLOCK | IN_CLOEXEC))?
        };
        Ok(Self(file))
    }

    /// starts watching the names in this directory
    pub fn dir(&self, dir: fd::BorrowedFd<'_>) -> Result<watch::Dir, watch::Error> {
        use std::io::Write as _;
        let kind = kind(dir)?;
        if !OURS.contains(&kind) {
            return Err(watch::Error::Foreign(kind));
        }
        let mut path = [0; 32];
        if let Err(cause) = write!(path.as_mut_slice(), "/proc/self/fd/{}", dir.as_raw_fd()) {
            kernel::raw::Native::invalid(format_args!("watch path {cause}"));
        }
        // SAFETY: a NUL-terminated path that lives through the call
        let number = unsafe {
            use libc::{IN_ONLYDIR, inotify_add_watch};
            let path = path.as_ptr().cast();
            inotify_add_watch(self.0.as_raw_fd(), path, NAMES | IN_ONLYDIR)
        };
        match num::NonZeroU32::new(number.max(0).cast_unsigned()) {
            Some(number) => Ok(number.into()),
            None => Err(kernel::raw::Native::last().into()),
        }
    }

    /// stops watching; a directory already gone is no error
    pub fn leave(&self, dir: watch::Dir) {
        let number = num::NonZeroU32::from(dir).get().cast_signed();
        // SAFETY: it takes integers only
        let _ = unsafe {
            use libc::inotify_rm_watch;
            inotify_rm_watch(self.0.as_raw_fd(), number)
        };
    }

    pub fn read<'a>(
        &self,
        room: &'a mut [mem::MaybeUninit<u8>; 4096],
    ) -> Result<Option<Changes<'a>>, kernel::Error> {
        use dope_sys::fd::{Read, Transfer};
        let bytes = match Read::fill(self.0.as_fd(), room) {
            Ok(bytes) => bytes,
            Err(Transfer::Pending(_)) => return Ok(None),
            Err(Transfer::Failed(cause)) => return Err(cause),
        };
        match bytes.as_chunks() {
            (rows, []) => Ok(Some(Changes(rows))),
            (_, rest) => broken(rest.len()),
        }
    }
}

impl fd::AsFd for Watch {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.0.as_fd()
    }
}

/// the filesystem type of this directory
fn kind(dir: fd::BorrowedFd<'_>) -> Result<u32, kernel::Error> {
    use libc::statfs;
    let mut facts = mem::MaybeUninit::<statfs>::uninit();
    // SAFETY: a record that the call fills when it succeeds
    unsafe {
        use libc::fstatfs;
        kernel::raw::Native::zero(fstatfs(dir.as_raw_fd(), facts.as_mut_ptr()))?;
        Ok(facts.assume_init().f_type as u32)
    }
}

#[cold]
fn broken(len: usize) -> ! {
    kernel::raw::Native::invalid(format_args!("inotify record {len}"))
}

impl<'a> Iterator for Changes<'a> {
    type Item = watch::Change<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        use libc::{IN_IGNORED, IN_Q_OVERFLOW, IN_UNMOUNT};
        let (head, rest) = self.0.split_first()?;
        let ([number, mask, _, len], []) = head.as_chunks::<4>() else {
            broken(head.len());
        };
        let [number, mask, len] = [*number, *mask, *len].map(u32::from_ne_bytes);
        let Some((name, rest)) = rest.split_at_checked(len as usize / HEAD) else {
            broken(len as usize);
        };
        self.0 = rest;
        if mask & IN_Q_OVERFLOW != 0 {
            return Some(watch::Change::Lost);
        }
        let Some(dir) = num::NonZeroU32::new(number).map(watch::Dir::from) else {
            broken(HEAD);
        };
        Some(if mask & (IN_IGNORED | IN_UNMOUNT) != 0 {
            watch::Change::Gone(dir)
        } else {
            let name = name.as_flattened();
            let end = name.iter().position(|&byte| byte == 0);
            watch::Change::Name(dir, &name[..end.unwrap_or(name.len())])
        })
    }
}

const _: () = {
    use std::mem::offset_of;
    assert!(HEAD == 16 && offset_of!(libc::inotify_event, wd) == 0);
    assert!(offset_of!(libc::inotify_event, mask) == 4);
    assert!(offset_of!(libc::inotify_event, len) == 12);
};
