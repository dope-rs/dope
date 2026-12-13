mod dir;
mod native;
mod source;

use std::{
    mem,
    os::fd::{AsRawFd as _, BorrowedFd, FromRawFd as _, OwnedFd},
};

use crate::{Backend, Errno, Issued, Metadata, ThreadBound, Watch, kernel, pipe};

pub(super) fn completed(issued: Issued<(), (), &Metadata>) -> &libc::statx {
    let ((), (), output) = issued.into_parts();
    // SAFETY: the successful native writer initialized the complete statx.
    unsafe { output.0.assume_init_ref() }
}

pub(crate) fn pipe(flags: libc::c_int) -> Result<(OwnedFd, OwnedFd), pipe::Error> {
    let mut fds = mem::MaybeUninit::<[OwnedFd; 2]>::uninit();
    // SAFETY: OwnedFd has RawFd's representation. Zero transfers both new descriptors.
    unsafe {
        let status = libc::pipe2(fds.as_mut_ptr().cast(), flags);
        kernel::raw::Status::new(status)
            .try_zero::<Backend, Errno>()
            .map_err(pipe::Error::Open)?;
        Ok(fds.assume_init().into())
    }
}

pub(super) enum WatchPath<'a> {
    Name(&'a std::ffi::CStr),
    Dir(BorrowedFd<'a>),
}

const CHANGES: u32 = libc::IN_CREATE
    | libc::IN_DELETE
    | libc::IN_MOVED_FROM
    | libc::IN_MODIFY
    | libc::IN_CLOSE_WRITE
    | libc::IN_ATTRIB;

pub(super) fn register(path: WatchPath<'_>) -> Result<Watch, Errno> {
    // SAFETY: init transfers one descriptor or leaves this thread's errno.
    let file = unsafe {
        let raw = libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC);
        let value = kernel::raw::Status::new(raw).try_value::<Backend, Errno>()?;
        OwnedFd::from_raw_fd(value.get())
    };
    let mut name;
    let (path, mask) = match path {
        WatchPath::Name(path) => (path.as_ptr(), libc::IN_DONT_FOLLOW),
        WatchPath::Dir(dir) => {
            const PREFIX: &[u8] = b"/proc/self/fd/";
            name = [0u8; PREFIX.len() + 12];
            let mut at = name.len() - 1;
            let fd = dir.as_raw_fd();
            let mut n = fd.unsigned_abs();
            loop {
                at -= 1;
                name[at] = b'0' + (n % 10) as u8;
                n /= 10;
                if n == 0 {
                    break;
                }
            }
            if fd < 0 {
                at -= 1;
                name[at] = b'-';
            }
            let start = at - PREFIX.len();
            name[start..at].copy_from_slice(PREFIX);
            (name[start..].as_ptr().cast(), CHANGES)
        }
    };
    // SAFETY: the descriptor and terminated path stay live for this one registration.
    unsafe {
        let raw = libc::inotify_add_watch(
            file.as_raw_fd(),
            path,
            mask | libc::IN_MOVED_TO | libc::IN_MOVE_SELF | libc::IN_DELETE_SELF | libc::IN_ONLYDIR,
        );
        kernel::raw::Status::new(raw).try_value::<Backend, Errno>()?;
    }
    Ok(Watch {
        file,
        thread: ThreadBound::NEW,
    })
}
