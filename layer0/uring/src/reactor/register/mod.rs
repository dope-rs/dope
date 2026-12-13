mod attempt;
mod cleanup;
pub(crate) use attempt::Attempt;
pub(crate) use cleanup::Cleanup;
use dope_sys::{
    io::{pipe, reactor::submit::Target as _},
    kernel,
    ring::register,
};
pub mod owned;
mod probe;

use std::{mem, os::fd, ptr};

use o3::base::{marker::ThreadBound, num::bounded};
pub(crate) use probe::Probe;

use crate::{
    error,
    reactor::{ring, sq},
};

#[derive(Debug)]
pub struct Authority(u32);

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum Sentinel {
    Capacity(bounded::raw::U32<1, { 1 << 24 }>),
    Pipe(pipe::Error),
    Install(crate::Update),
    Close(dope_sys::Errno),
}

pub struct Register<'a> {
    fd: &'a ring::ffi::Fd,
    _thread: ThreadBound,
}

type Remove = register::Remove<owned::Occupied, kernel::Errno<error::Register<6>>>;

impl Authority {
    pub(crate) const fn index(&self) -> u32 {
        self.0
    }

    pub(crate) fn register(fd: &ring::ffi::Fd) -> Result<Self, kernel::Errno<error::Register<20>>> {
        use crate::reactor::ring::ffi;

        let mut payload = ffi::Resource {
            offset: ffi::FILE_INDEX_ALLOC,
            reserved: 0,
            data: u64::from(fd.raw()),
        };
        fd.register(ffi::REGISTER, &mut payload)?;
        Ok(Self(payload.offset))
    }
}

impl<'a> Register<'a> {
    pub(crate) const fn new(fd: &'a ring::ffi::Fd) -> Self {
        Self {
            fd,
            _thread: ThreadBound::NEW,
        }
    }

    pub(crate) fn buffer(
        &mut self,
        payload: &mut ring::ffi::Buffers,
    ) -> Result<(), kernel::Errno<error::Register<22>>> {
        use crate::reactor::ring::ffi;

        self.fd.register(ffi::REGISTER_BUFFER, payload)
    }

    pub(crate) fn unbuffer(
        &mut self,
        group: u16,
    ) -> Result<(), kernel::Errno<error::Register<23>>> {
        use crate::reactor::ring::ffi;

        let mut payload = ffi::Buffers {
            ring_address: 0,
            ring_entries: 0,
            group,
            flags: 0,
            reserved: [0; 3],
        };
        self.fd.register(ffi::UNREGISTER_BUFFER, &mut payload)
    }

    pub fn cancel_all(&mut self) -> Result<(), kernel::Errno<error::Register<24>>> {
        use crate::reactor::ring::ffi;

        let mut payload = ffi::SyncCancel {
            address: 0,
            file: -1,
            flags: 1 << 2,
            timeout: ffi::Timespec {
                seconds: -1,
                nanoseconds: -1,
            },
            opcode: 0,
            reserved: [0; 7],
            reserved2: [0; 3],
        };
        match self.fd.register(ffi::REGISTER_SYNC_CANCEL, &mut payload) {
            Err(error) if error.is_code(dope_sys::Errno::NOT_FOUND) => Ok(()),
            result => result,
        }
    }

    pub fn sparse_files<const MAX: u32>(
        &mut self,
        count: bounded::raw::U32<1, MAX>,
    ) -> Result<(), kernel::Errno<error::Register<13>>> {
        use crate::reactor::ring::ffi;

        let mut payload = ffi::Resources {
            count: count.get(),
            flags: ffi::RESOURCE_REGISTER_SPARSE,
            reserved: 0,
            data: 0,
            tags: 0,
        };
        self.fd.register(ffi::REGISTER_FILES, &mut payload)
    }
    pub fn file_range<const MAX: u32>(
        &mut self,
        len: bounded::raw::U32<0, MAX>,
    ) -> Result<(), kernel::Errno<error::Register<25>>> {
        use crate::reactor::ring::ffi;

        let mut payload = ffi::FileRange {
            offset: 0,
            len: len.get(),
            reserved: 0,
        };
        self.fd.register(ffi::REGISTER_FILE_RANGE, &mut payload)
    }
    pub fn install(
        &mut self,
        slot: sq::Fixed,
        file: fd::BorrowedFd<'_>,
    ) -> Result<(), kernel::Errno<error::Register<6>>> {
        self.update(slot, Some(file))
    }

    pub(crate) fn sentinel(&mut self, index: u32) -> Result<fd::OwnedFd, Sentinel> {
        use crate::Backend;
        use dope_sys::io::{fd::Fd as _, pipe::Pipe as _};
        use fd::AsFd as _;

        let [a, b, c, _] = index.to_le_bytes();
        let (reader, writer) = Backend::open().map_err(Sentinel::Pipe)?;
        self.install(sq::Fixed::new([a, b, c]), writer.as_fd())
            .map_err(Sentinel::Install)?;
        Backend::close(writer).map_err(Sentinel::Close)?;
        Ok(reader)
    }
    fn update(
        &mut self,
        slot: sq::Fixed,
        file: Option<fd::BorrowedFd<'_>>,
    ) -> Result<(), kernel::Errno<error::Register<6>>> {
        use fd::AsRawFd as _;

        use crate::reactor::ring::ffi;

        let raw = file.map_or(-1, |file| file.as_raw_fd());
        let mut payload = ffi::FilesUpdate {
            offset: slot.index(),
            reserved: 0,
            files: ptr::from_ref(&raw) as u64,
        };
        self.fd.register(ffi::REGISTER_FILES_UPDATE, &mut payload)
    }
    pub fn occupy(
        &mut self,
        slot: sq::Fixed,
        file: fd::BorrowedFd<'_>,
    ) -> Result<owned::Occupied, kernel::Errno<error::Register<6>>> {
        self.install(slot, file)?;
        Ok(owned::Occupied::new(slot))
    }
    pub fn try_remove(&mut self, file: owned::Occupied) -> Result<(), Remove> {
        self.update(file.slot(), None)
            .map_err(|failure| Remove { file, failure })
    }
}

const _: () = {
    assert!(mem::size_of::<Authority>() == mem::size_of::<u32>());
    assert!(mem::size_of::<Register<'static>>() == mem::size_of::<usize>());
    assert!(mem::align_of::<Register<'static>>() == mem::align_of::<usize>());
};
