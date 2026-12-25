use crate::queue;
use dope_sys::{kernel, ring};
use std::{os::fd, rc};

/// what a file request lends: the bytes, the file, a name and its directory
pub struct Job<M> {
    pub memory: M,
    pub file: Option<rc::Rc<crate::file::File>>,
    pub dir: Option<rc::Rc<crate::file::File>>,
    /// a name in `dir`; in a rename the old one in `file`, and the new one in `dir`
    pub names: [Option<std::ffi::CString>; 2],
    pub offset: u64,
    pub done: usize,
    pub with: crate::file::With,
}

impl<M> Job<M> {
    pub const fn new(memory: M) -> Self {
        use crate::file::How;
        Self {
            memory,
            file: None,
            dir: None,
            names: [None, None],
            offset: 0,
            done: 0,
            with: crate::file::With::How(How::READ),
        }
    }
}

pub(super) fn handle(file: &Option<rc::Rc<crate::file::File>>) -> fd::BorrowedFd<'_> {
    use std::os::fd::AsFd;
    match file {
        Some(file) => file.as_fd(),
        None => kernel::raw::Native::invalid(format_args!("job without its file")),
    }
}

impl<M, K> queue::Lend<K> for Job<M>
where
    K: for<'a> queue::Kind<Args<'a> = (fd::BorrowedFd<'a>, &'a std::ffi::CStr)>,
{
    fn lend(&mut self) -> K::Args<'_> {
        use crate::file::sealed::name::known;
        (handle(&self.dir), known(&self.names[0]))
    }
}

/// reads from `offset` on
pub enum Read {}

impl<F> queue::Lend<Read> for Job<queue::Loan<'_, F, queue::Page<'_>>> {
    fn lend(&mut self) -> (fd::BorrowedFd<'_>, queue::Space<'_>, u64) {
        (handle(&self.file), self.memory.space(), self.offset)
    }
}

impl queue::Kind for Read {
    const OP: u8 = queue::Row::LENT | ring::raw::READ;
    type Args<'a> = (fd::BorrowedFd<'a>, queue::Space<'a>, u64);
    type To<'d> = u32;
    type Reply = Result<u32, kernel::Error>;

    fn entry((file, space, offset): Self::Args<'_>, most: u32) -> ring::raw::Entry {
        use std::os::fd::AsRawFd;
        let bytes = space.rest();
        ring::raw::Entry {
            address: bytes.as_mut_ptr().expose_provenance() as u64,
            length: most.min(bytes.len() as u32),
            offset,
            ..ring::raw::Entry::new(ring::raw::READ, file.as_raw_fd())
        }
    }

    fn reply(row: queue::Row) -> Self::Reply {
        row.0.count()
    }
}

impl<M: AsRef<[u8]>> Job<M> {
    fn rest(&self) -> &[u8] {
        match self.memory.as_ref().get(self.done..) {
            Some(bytes) => bytes,
            None => kernel::raw::Native::invalid(format_args!("write progress {}", self.done)),
        }
    }
}

fn write((bytes, offset): (&[u8], u64), entry: ring::raw::Entry) -> ring::raw::Entry {
    use dope_sys::LIMIT;
    ring::raw::Entry {
        address: bytes.as_ptr().expose_provenance() as u64,
        length: bytes.len().min(LIMIT) as u32,
        offset,
        ..entry
    }
}

/// writes what is left after `done`
pub enum Write {}

impl<M: AsRef<[u8]>> queue::Lend<Write> for Job<M> {
    fn lend(&mut self) -> (fd::BorrowedFd<'_>, (&[u8], u64)) {
        // `NOWHERE` stays what it is
        let offset = self.offset.saturating_add(self.done as u64);
        (handle(&self.file), (self.rest(), offset))
    }
}

impl queue::Kind for Write {
    const OP: u8 = queue::Row::LENT | ring::raw::WRITE;
    type Args<'a> = (fd::BorrowedFd<'a>, (&'a [u8], u64));
    type To<'d> = ();
    type Reply = Result<u32, kernel::Error>;

    fn entry((file, rest): Self::Args<'_>, (): ()) -> ring::raw::Entry {
        use std::os::fd::AsRawFd;
        let mut entry = ring::raw::Entry::new(ring::raw::WRITE, file.as_raw_fd());
        entry.flags = ring::raw::ASYNC;
        write(rest, entry)
    }

    fn reply(row: queue::Row) -> Self::Reply {
        row.0.count()
    }
}

/// writes at the file's own position, its end under `O_APPEND`, or into a pipe
pub enum Append {}

impl<M: AsRef<[u8]>> queue::Lend<Append> for Job<M> {
    fn lend(&mut self) -> (&[u8], u64) {
        use dope_sys::ring::raw::NOWHERE;
        (self.rest(), NOWHERE)
    }
}

impl queue::Kind for Append {
    const OP: u8 = queue::Row::LENT | queue::Row::TWIN | ring::raw::WRITE;
    type Args<'a> = (&'a [u8], u64);
    type To<'d> = queue::Slot<'d>;
    type Reply = Result<u32, kernel::Error>;

    fn entry(rest: Self::Args<'_>, slot: queue::Slot<'_>) -> ring::raw::Entry {
        write(rest, slot.entry(ring::raw::WRITE))
    }

    fn reply(row: queue::Row) -> Self::Reply {
        row.0.count()
    }
}

/// connects the socket to `peer`, and waits for a place in his line
pub enum Dial {}

impl<M> queue::Lend<Dial> for Job<M> {
    fn lend(&mut self) -> (fd::BorrowedFd<'_>, &[u8]) {
        let crate::file::With::Peer(peer) = &self.with else {
            kernel::raw::Native::invalid(format_args!("job without its peer"))
        };
        (handle(&self.file), peer.as_addr().as_bytes())
    }
}

impl queue::Kind for Dial {
    const OP: u8 = ring::raw::CONNECT;
    type Args<'a> = (fd::BorrowedFd<'a>, &'a [u8]);
    type To<'d> = ();
    type Reply = Result<(), kernel::Error>;

    fn entry((file, peer): Self::Args<'_>, (): ()) -> ring::raw::Entry {
        use std::os::fd::AsRawFd;
        ring::raw::Entry {
            address: peer.as_ptr().expose_provenance() as u64,
            offset: peer.len() as u64,
            ..ring::raw::Entry::new(Self::OP, file.as_raw_fd())
        }
    }

    fn reply(row: queue::Row) -> Self::Reply {
        row.0.unit()
    }
}

/// flushes the file to disk
pub enum Sync {}

impl<M> queue::Lend<Sync> for Job<M> {
    fn lend(&mut self) -> fd::BorrowedFd<'_> {
        handle(&self.file)
    }
}

impl queue::Kind for Sync {
    const OP: u8 = ring::raw::FSYNC;
    type Args<'a> = fd::BorrowedFd<'a>;
    type To<'d> = dope_sys::file::Sync;
    type Reply = Result<(), kernel::Error>;

    fn entry(file: fd::BorrowedFd<'_>, kind: Self::To<'_>) -> ring::raw::Entry {
        use std::os::fd::AsRawFd;
        ring::raw::Entry {
            flags: ring::raw::ASYNC,
            options: matches!(kind, dope_sys::file::Sync::Data) as u32,
            ..ring::raw::Entry::new(Self::OP, file.as_raw_fd())
        }
    }

    fn reply(row: queue::Row) -> Self::Reply {
        row.0.unit()
    }
}
