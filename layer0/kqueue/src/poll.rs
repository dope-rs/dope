use crate::sealed::{calls, queue};
use dope_sys::{
    file, kernel,
    ring::{self, soft},
};
use std::{
    net,
    os::fd::{self, AsFd as _},
    time,
};

/// the readiness queue of the emulated ring
pub struct Poll {
    queue: queue::Queue,
    asked: Vec<queue::Event>,
}

fn settle(child: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
    use dope_sys::{Cloexec, Nonblock};
    Cloexec::set(child)?;
    Nonblock::set(child)?;
    crate::Host::sigpipe(child)
}

/// of an open: a file without a name, which only this system's ring understands
const STAGE: libc::c_int = libc::O_EXEC | libc::O_RDWR | libc::O_CLOEXEC;
/// of an open: a path must not lead out of its folder
const O_RESOLVE_BENEATH: libc::c_int = 0x1000;

/// an older system passes over that flag in silence
fn stays() -> Result<(), ring::Refuse> {
    use dope_sys::file::{CLOEXEC, DIR};
    let within = dope_sys::file::Base::Cwd
        .open(c"/dev", DIR | CLOEXEC, 0)
        .and_then(|dir| {
            let flags = DIR | CLOEXEC | O_RESOLVE_BENEATH;
            dope_sys::file::Base::Dir(dir.as_fd()).open(c"..", flags, 0)
        });
    match within {
        Ok(_out) => Err(ring::Refuse::Bare("macOS 15.4 or newer is needed")),
        Err(_kept) => Ok(()),
    }
}

impl soft::Posix for Poll {
    const STAGE: i32 = STAGE;
    type Host = crate::Host;

    fn new() -> Result<Self, ring::Refuse> {
        stays()?;
        Ok(Self {
            queue: queue::Queue::open().map_err(ring::Refuse::Failed)?,
            asked: Vec::with_capacity(soft::MOST),
        })
    }

    fn arm(&mut self, file: fd::BorrowedFd<'_>, way: soft::Way, slot: u32) {
        self.asked.push(queue::Event::new(file, way, slot));
    }

    fn wait<'a>(
        &mut self,
        limit: Option<time::Duration>,
        found: &'a mut [(u32, soft::Way); soft::MOST],
    ) -> Result<&'a [(u32, soft::Way)], kernel::Error> {
        let mut rows = [queue::Event::BLANK; soft::MOST];
        let rows = self.queue.turn(&self.asked, &mut rows, limit);
        self.asked.clear();
        let rows = rows?;
        for (place, row) in found.iter_mut().zip(rows) {
            *place = row.into();
        }
        Ok(&found[..rows.len()])
    }

    fn accept(
        door: fd::BorrowedFd<'_>,
    ) -> Result<(fd::OwnedFd, Option<net::SocketAddr>), kernel::Error> {
        use dope_sys::socket::{
            Addr,
            addr::Storage,
            option::{Kind, Source as _},
        };
        use libc::IPPROTO_TCP;
        use o3::proof::Primal as _;
        let mut from = Storage::BLANK;
        let (child, from) = Addr::accept(door, &mut from)?;
        if let Err(cause) = settle(child.as_fd()) {
            return Err(match cause {
                kernel::Error::EINVAL => kernel::Error::ECONNABORTED,
                _ => cause,
            });
        }
        let idle = crate::Host::IDLE;
        if let Ok(span) = Kind::read(door, IPPROTO_TCP, idle) {
            let _ = Kind::set(child.as_fd(), IPPROTO_TCP, idle, &[span]);
        }
        Ok((child, from.and_then(|from| from.into_std().ok())))
    }

    fn open(
        dir: fd::BorrowedFd<'_>,
        name: &std::ffi::CStr,
        [flags, mode, resolve]: [u64; 3],
    ) -> Result<fd::OwnedFd, kernel::Error> {
        use dope_sys::ring::raw::BENEATH;
        use libc::O_NOFOLLOW;
        let mut flags = flags as libc::c_int;
        let (dir, mode) = (dope_sys::file::Base::Dir(dir), mode as u32);
        if flags == STAGE {
            use libc::{O_CREAT, O_EXCL};
            use std::ffi::CString;
            flags = flags & !libc::O_EXEC | O_CREAT | O_EXCL | O_NOFOLLOW;
            return Ok(dir.open(&CString::from(dope_sys::file::Near::new()?), flags, mode)?);
        }
        if resolve != 0 {
            flags |= O_RESOLVE_BENEATH;
        }
        if resolve == BENEATH {
            use libc::O_NOFOLLOW_ANY;
            flags = flags & !O_NOFOLLOW | O_NOFOLLOW_ANY;
        }
        dir.open(name, flags, mode).map_err(|cause| {
            use libc::ENOTCAPABLE;
            use std::num::NonZeroI32;
            let cause = kernel::Error::from(cause);
            // Linux says it so
            if NonZeroI32::from(cause).get() == ENOTCAPABLE {
                kernel::Error::EXDEV
            } else {
                cause
            }
        })
    }

    fn link(
        [file, dir]: [fd::BorrowedFd<'_>; 2],
        name: &std::ffi::CStr,
    ) -> Result<(), kernel::Error> {
        use crate::sealed::calls::Path;
        let path = Path::of(file)?;
        let path = path.as_ref();
        if dope_sys::file::Near::ends(path) {
            calls::claim(None, path, dir, name)
        } else {
            Ok(dope_sys::file::Base::Cwd.link(path, dope_sys::file::Base::Dir(dir), name)?)
        }
    }

    fn rename(
        [from, to]: [fd::BorrowedFd<'_>; 2],
        [old, new]: [&std::ffi::CStr; 2],
        kind: file::Rename,
    ) -> Result<(), kernel::Error> {
        match kind {
            file::Rename::New => calls::claim(Some(from), old, to, new),
            file::Rename::Replace => Ok(dope_sys::file::Base::Dir(from).rename(
                old,
                dope_sys::file::Base::Dir(to),
                new,
            )?),
        }
    }

    fn sync(file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error> {
        use crate::sealed::calls::sync;
        sync(file)
    }
}

const _: () = {
    use dope_sys::{ring::NAME, socket::msg::MAX};
    use libc::IOV_MAX;
    assert!(MAX == IOV_MAX as usize && NAME == 28);
};
