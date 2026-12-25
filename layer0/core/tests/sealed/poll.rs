use dope_sys::{
    file, kernel,
    ring::{self, soft},
};
use std::{
    net,
    os::fd::{self, AsRawFd as _, FromRawFd as _},
    time,
};

pub struct Poll(Vec<(fd::RawFd, soft::Way, u32)>);

fn done(code: libc::c_long) -> Result<libc::c_int, kernel::Error> {
    if code < 0 {
        use std::io::Error;
        Err(Error::last_os_error().into())
    } else {
        Ok(code as libc::c_int)
    }
}

impl soft::Posix for Poll {
    const STAGE: i32 = libc::O_TMPFILE | libc::O_RDWR | libc::O_CLOEXEC;
    type Host = native::Host;

    fn new() -> Result<Self, ring::Refuse> {
        Ok(Self(Vec::new()))
    }

    fn arm(&mut self, file: fd::BorrowedFd<'_>, way: soft::Way, slot: u32) {
        self.0.push((file.as_raw_fd(), way, slot));
    }

    fn wait<'a>(
        &mut self,
        limit: Option<time::Duration>,
        found: &'a mut [(u32, soft::Way); soft::MOST],
    ) -> Result<&'a [(u32, soft::Way)], kernel::Error> {
        let millis = limit.map_or(-1, |limit| limit.as_nanos().div_ceil(1_000_000) as i32);
        let mut files: Vec<_> = self
            .0
            .iter()
            .map(|&(fd, way, _)| {
                use libc::{POLLIN, POLLOUT, pollfd};
                let events = match way {
                    soft::Way::In => POLLIN,
                    soft::Way::Out => POLLOUT,
                };
                let revents = 0;
                pollfd {
                    fd,
                    events,
                    revents,
                }
            })
            .collect();
        // SAFETY: a live list with its length
        unsafe {
            use libc::poll;
            poll(files.as_mut_ptr(), files.len() as _, millis)
        };
        let (mut count, mut files) = (0, files.iter());
        self.0.retain(|&(_, way, slot)| {
            let is_found =
                files.next().is_some_and(|file| file.revents != 0) && count < found.len();
            if is_found {
                found[count] = (slot, way);
                count += 1;
            }
            !is_found
        });
        Ok(&found[..count])
    }

    fn accept(
        door: fd::BorrowedFd<'_>,
    ) -> Result<(fd::OwnedFd, Option<net::SocketAddr>), kernel::Error> {
        // SAFETY: a live listener, and the result is a fresh descriptor
        let child = unsafe {
            use libc::{SOCK_CLOEXEC, SOCK_NONBLOCK, accept4};
            use std::{net::TcpStream, ptr::null_mut};
            let flags = SOCK_CLOEXEC | SOCK_NONBLOCK;
            let raw = accept4(door.as_raw_fd(), null_mut(), null_mut(), flags);
            TcpStream::from_raw_fd(done(raw.into())?)
        };
        let from = child.peer_addr().ok();
        Ok((child.into(), from))
    }

    fn open(
        dir: fd::BorrowedFd<'_>,
        name: &std::ffi::CStr,
        how: [u64; 3],
    ) -> Result<fd::OwnedFd, kernel::Error> {
        // SAFETY: the directory, name and record live through the call, and the result is a fresh descriptor
        unsafe {
            use libc::{SYS_openat2, syscall};
            let raw = syscall(SYS_openat2, dir.as_raw_fd(), name.as_ptr(), &how, 24);
            Ok(fd::OwnedFd::from_raw_fd(done(raw)?))
        }
    }

    fn link(
        [file, dir]: [fd::BorrowedFd<'_>; 2],
        name: &std::ffi::CStr,
    ) -> Result<(), kernel::Error> {
        // SAFETY: live descriptors and names
        let code = unsafe {
            use libc::{AT_EMPTY_PATH, linkat};
            let (file, dir) = (file.as_raw_fd(), dir.as_raw_fd());
            linkat(file, c"".as_ptr(), dir, name.as_ptr(), AT_EMPTY_PATH)
        };
        done(code.into()).map(drop)
    }

    fn rename(
        [from, to]: [fd::BorrowedFd<'_>; 2],
        [old, new]: [&std::ffi::CStr; 2],
        kind: file::Rename,
    ) -> Result<(), kernel::Error> {
        use libc::RENAME_NOREPLACE;
        let flags = match kind {
            file::Rename::New => RENAME_NOREPLACE,
            file::Rename::Replace => 0,
        };
        // SAFETY: live descriptors and names
        let code = unsafe {
            use libc::renameat2;
            let (from, to) = (from.as_raw_fd(), to.as_raw_fd());
            renameat2(from, old.as_ptr(), to, new.as_ptr(), flags)
        };
        done(code.into()).map(drop)
    }

    fn sync(file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        // SAFETY: a live descriptor
        let code = unsafe {
            use libc::fsync;
            fsync(file.as_raw_fd())
        };
        done(code.into()).map(drop)
    }
}
