use crate::{
    sealed::{calls, queue},
    stage,
};
use dope_sys::{file, kernel, ring::soft};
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

impl soft::Posix for Poll {
    const STAGE: i32 = stage::FLAGS;
    type Host = crate::Host;

    fn new() -> Result<Self, kernel::Error> {
        Ok(Self {
            queue: queue::Queue::open()?,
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
        use libc::{O_NOFOLLOW, c_int};
        let mut flags = flags as c_int;
        let (dir, mode) = (dope_sys::file::Base::Dir(dir), mode as u32);
        if flags == stage::FLAGS {
            use libc::{O_CREAT, O_EXCL, O_EXEC};
            flags = flags & !O_EXEC | O_CREAT | O_EXCL | O_NOFOLLOW;
            return Ok(dir.open(&stage::name()?, flags, mode)?);
        }
        if resolve != 0 {
            use libc::O_NOFOLLOW_ANY;
            flags = flags & !O_NOFOLLOW | O_NOFOLLOW_ANY;
        }
        Ok(dir.open(name, flags, mode)?)
    }

    fn link(
        [file, dir]: [fd::BorrowedFd<'_>; 2],
        name: &std::ffi::CStr,
    ) -> Result<(), kernel::Error> {
        use crate::{sealed::calls::Path, stage::is_own};
        let path = Path::of(file)?;
        let path = path.as_ref();
        if is_own(path) {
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
