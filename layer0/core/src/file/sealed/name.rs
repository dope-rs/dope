use crate::{file::sealed::job, queue};
use dope_sys::{kernel, ring};
use std::os::fd;

pub(super) fn known(name: &Option<std::ffi::CString>) -> &std::ffi::CStr {
    match name {
        Some(name) => name,
        None => kernel::raw::Native::invalid(format_args!("job without its name")),
    }
}

fn at(op: u8, file: fd::BorrowedFd<'_>, name: &std::ffi::CStr) -> ring::raw::Entry {
    use dope_sys::ring::raw::ASYNC;
    use std::os::fd::AsRawFd;
    ring::raw::Entry {
        flags: ASYNC,
        address: name.as_ptr().expose_provenance() as u64,
        ..ring::raw::Entry::new(op, file.as_raw_fd())
    }
}

/// opens the name in `dir` as `how` says, or `dir` itself without one
pub enum Open {}

impl<M> queue::Lend<Open> for job::Job<M> {
    fn lend(&mut self) -> <Open as queue::Kind>::Args<'_> {
        let name = self.names[0].as_deref().unwrap_or(c".");
        let crate::file::With::How(how) = &self.with else {
            kernel::raw::Native::invalid(format_args!("job that does not say how to open"))
        };
        (job::handle(&self.dir), name, how)
    }
}

impl queue::Kind for Open {
    const OP: u8 = ring::raw::OPEN;
    type Args<'a> = (fd::BorrowedFd<'a>, &'a std::ffi::CStr, &'a crate::file::How);
    type To<'d> = ();
    type Reply = Result<crate::file::File, dope_sys::file::Open>;

    fn entry((dir, name, how): Self::Args<'_>, (): ()) -> ring::raw::Entry {
        ring::raw::Entry {
            flags: 0,
            offset: (&raw const *how).expose_provenance() as u64,
            length: size_of::<crate::file::How>() as u32,
            ..at(Self::OP, dir, name)
        }
    }

    fn reply(row: queue::Row) -> Self::Reply {
        row.0.unit()?;
        // SAFETY: the open succeeded, so the row holds a fresh descriptor, and it is consumed here
        let file = unsafe {
            use std::os::fd::{FromRawFd as _, OwnedFd};
            OwnedFd::from_raw_fd(row.0.value)
        };
        Ok(file.into())
    }
}

/// links the open file into `dir`
pub enum Link {}

impl<M> queue::Lend<Link> for job::Job<M> {
    fn lend(&mut self) -> <Link as queue::Kind>::Args<'_> {
        let name = known(&self.names[0]);
        (job::handle(&self.file), job::handle(&self.dir), name)
    }
}

impl queue::Kind for Link {
    const OP: u8 = ring::raw::LINK;
    type Args<'a> = (fd::BorrowedFd<'a>, fd::BorrowedFd<'a>, &'a std::ffi::CStr);
    type To<'d> = ();
    type Reply = Result<(), dope_sys::file::Open>;

    fn entry((file, dir, name): Self::Args<'_>, (): ()) -> ring::raw::Entry {
        use dope_sys::ring::raw::SELF;
        use std::os::fd::AsRawFd;
        ring::raw::Entry {
            offset: name.as_ptr().expose_provenance() as u64,
            length: dir.as_raw_fd().cast_unsigned(),
            options: SELF,
            ..at(Self::OP, file, c"")
        }
    }

    fn reply(row: queue::Row) -> Self::Reply {
        Ok(row.0.unit()?)
    }
}

/// asks what lies under the name in `dir`, a link not followed
pub enum Look {}

impl<M> queue::Lend<Look> for job::Job<M> {
    fn lend(&mut self) -> <Look as queue::Kind>::Args<'_> {
        let name = known(&self.names[0]);
        let crate::file::With::Facts(room) = &mut self.with else {
            kernel::raw::Native::invalid(format_args!("job without room for facts"))
        };
        (job::handle(&self.dir), name, room)
    }
}

impl queue::Kind for Look {
    const OP: u8 = queue::Row::LENT | ring::raw::FACTS;
    type Args<'a> = (
        fd::BorrowedFd<'a>,
        &'a std::ffi::CStr,
        &'a mut ring::raw::Stat,
    );
    type To<'d> = ();
    type Reply = Result<(), dope_sys::file::Lookup>;

    fn entry((dir, name, room): Self::Args<'_>, (): ()) -> ring::raw::Entry {
        use dope_sys::ring::raw::{BASIC, LINKS};
        ring::raw::Entry {
            offset: (&raw mut *room).expose_provenance() as u64,
            length: BASIC,
            options: LINKS,
            ..at(ring::raw::FACTS, dir, name)
        }
    }

    fn reply(row: queue::Row) -> Self::Reply {
        Ok(row.0.unit()?)
    }
}

/// renames the first name in the folder `file` to the second in `dir`
pub enum Rename {}

impl<M> queue::Lend<Rename> for job::Job<M> {
    fn lend(&mut self) -> <Rename as queue::Kind>::Args<'_> {
        let [old, new] = &self.names;
        let folders = [job::handle(&self.file), job::handle(&self.dir)];
        (folders, [known(old), known(new)])
    }
}

impl queue::Kind for Rename {
    const OP: u8 = ring::raw::RENAME;
    type Args<'a> = ([fd::BorrowedFd<'a>; 2], [&'a std::ffi::CStr; 2]);
    type To<'d> = dope_sys::file::Rename;
    type Reply = Result<(), dope_sys::file::Open>;

    fn entry(([from, to], [old, new]): Self::Args<'_>, kind: Self::To<'_>) -> ring::raw::Entry {
        use dope_sys::ring::raw::NEW;
        use std::os::fd::AsRawFd;
        ring::raw::Entry {
            offset: new.as_ptr().expose_provenance() as u64,
            length: to.as_raw_fd().cast_unsigned(),
            options: match kind {
                dope_sys::file::Rename::New => NEW,
                dope_sys::file::Rename::Replace => 0,
            },
            ..at(Self::OP, from, old)
        }
    }

    fn reply(row: queue::Row) -> Self::Reply {
        Ok(row.0.unit()?)
    }
}

/// makes a directory in `dir`
pub enum Folder {}

impl queue::Kind for Folder {
    const OP: u8 = ring::raw::FOLDER;
    type Args<'a> = (fd::BorrowedFd<'a>, &'a std::ffi::CStr);
    type To<'d> = u64;
    type Reply = Result<(), dope_sys::file::Open>;

    fn entry((dir, name): Self::Args<'_>, mode: u64) -> ring::raw::Entry {
        ring::raw::Entry {
            length: mode as u32,
            ..at(Self::OP, dir, name)
        }
    }

    fn reply(row: queue::Row) -> Self::Reply {
        Ok(row.0.unit()?)
    }
}

/// removes the name from `dir`
pub enum Unlink {}

impl queue::Kind for Unlink {
    const OP: u8 = ring::raw::UNLINK;
    type Args<'a> = (fd::BorrowedFd<'a>, &'a std::ffi::CStr);
    type To<'d> = ();
    type Reply = Result<(), dope_sys::file::Lookup>;

    fn entry((dir, name): Self::Args<'_>, (): ()) -> ring::raw::Entry {
        at(Self::OP, dir, name)
    }

    fn reply(row: queue::Row) -> Self::Reply {
        Ok(row.0.unit()?)
    }
}
