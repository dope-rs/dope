use std::{
    mem::{MaybeUninit, size_of},
    os::fd::{AsFd, AsRawFd, BorrowedFd},
    ptr,
};

use dope_sys::{
    engine::admit::{self, Context},
    io::{
        self, file,
        socket::{accept::Batch, addr},
    },
    table::token::{Codec, host},
};
use o3::buffer::bytes::{self, bounded};

use crate::{
    Backend,
    reactor::{
        op::{files, sockets},
        sq::{self, entry::Command},
        types::OpenHow,
    },
};

impl<C, T> admit::raw::Retain<C> for sq::raw::Vacancy<'_, T>
where
    C: Context<Native = Backend, Key = <T::Context as host::Context>::Key>,
    T: Codec,
{
    unsafe fn send(
        self,
        slot: sq::Fixed,
        input: bytes::Prefix<'_, { i32::MAX as usize }>,
        key: C::Key,
    ) {
        self.push_send(sq::Descriptor::Fixed(slot), input, T::flight(key));
    }

    unsafe fn send_fd(
        self,
        _: <Backend as Batch>::Permit,
        fd: BorrowedFd<'_>,
        input: bytes::Prefix<'_, { i32::MAX as usize }>,
        key: C::Key,
    ) {
        self.push_send(fd.into(), input, T::flight(key));
    }

    unsafe fn send_msg<'a>(self, slot: sq::Fixed, message: impl io::raw::Message<'a>, key: C::Key) {
        let request = sq::Borrowed::new(sockets::send_msg(sq::Descriptor::Fixed(slot), message));
        // SAFETY: the host retains the complete immutable message graph.
        unsafe { self.push(request, T::flight(key)) };
    }

    unsafe fn accept(self, listener: sq::Fixed, peer: &mut addr::Storage, key: C::Key) {
        let (address, length) = peer.prepare();
        let mut entry = sockets::accept::<true, false>(listener);
        let fields = entry.fields();
        fields.command.address = ptr::from_mut(address) as u64;
        fields.command.offset = (ptr::from_mut(length) as u64).to_ne_bytes();
        // SAFETY: the host retains both exclusive outputs through completion.
        unsafe { self.push(sq::Borrowed::new(entry), T::flight(key)) };
    }

    unsafe fn connect(self, slot: sq::Fixed, address: addr::Addr<'_>, key: C::Key) {
        // SAFETY: the host retains the address through this flight.
        let request = unsafe { crate::raw::Deferred::new(slot, address) };
        request.submit(self, T::flight(key));
    }

    unsafe fn submit(self, request: sq::Borrowed<'_>, key: C::Key) {
        // SAFETY: the host retains every encoded borrow through this flight's completion.
        unsafe { self.push(request, T::flight(key)) };
    }

    unsafe fn open(
        self,
        dir: BorrowedFd<'_>,
        path: &std::ffi::CStr,
        options: &OpenHow,
        key: C::Key,
    ) {
        self.push_file(
            files::OPEN,
            dir.as_raw_fd(),
            sq::Flags::NONE,
            T::flight(key),
            Command {
                address: path.as_ptr() as u64,
                length: size_of::<OpenHow>() as u32,
                offset: (ptr::from_ref(options) as u64).to_ne_bytes(),
                ..Command::default()
            },
        );
    }

    unsafe fn read_at(
        self,
        fd: BorrowedFd<'_>,
        output: bounded::Value<&mut [MaybeUninit<u8>]>,
        offset: file::Offset,
        key: C::Key,
    ) {
        self.read(fd, output, offset.get(), sq::Flags::ASYNC, T::flight(key));
    }

    unsafe fn write_at(
        self,
        fd: BorrowedFd<'_>,
        input: bytes::Prefix<'_, { i32::MAX as usize }>,
        offset: file::Offset,
        key: C::Key,
    ) {
        let input = input.as_slice();
        self.push_file(
            files::WRITE,
            fd.as_raw_fd(),
            sq::Flags::ASYNC,
            T::flight(key),
            Command {
                address: input.as_ptr() as u64,
                length: input.len() as u32,
                offset: offset.get().to_ne_bytes(),
                ..Command::default()
            },
        );
    }

    unsafe fn metadata(self, fd: BorrowedFd<'_>, output: &mut crate::raw::Metadata, key: C::Key) {
        self.push_file(
            files::METADATA,
            fd.as_raw_fd(),
            sq::Flags::ASYNC,
            T::flight(key),
            Command {
                address: c"".as_ptr() as u64,
                length: crate::raw::Metadata::MASK | libc::STATX_INO,
                offset: (output.0.as_mut_ptr() as u64).to_ne_bytes(),
                options: libc::AT_EMPTY_PATH as u32,
                ..Command::default()
            },
        );
    }

    unsafe fn sync(self, fd: BorrowedFd<'_>, mode: file::Sync, key: C::Key) {
        self.push_file(
            files::SYNC,
            fd.as_raw_fd(),
            sq::Flags::ASYNC,
            T::flight(key),
            Command {
                options: mode as u32,
                ..Command::default()
            },
        );
    }

    unsafe fn rename(
        self,
        dir: BorrowedFd<'_>,
        old: &std::ffi::CStr,
        new: &std::ffi::CStr,
        key: C::Key,
    ) {
        let dir = dir.as_raw_fd();
        self.push_file(
            files::RENAME,
            dir,
            sq::Flags::ASYNC,
            T::flight(key),
            Command {
                address: old.as_ptr() as u64,
                length: dir as u32,
                offset: (new.as_ptr() as u64).to_ne_bytes(),
                ..Command::default()
            },
        );
    }

    unsafe fn unlink(self, dir: BorrowedFd<'_>, name: &std::ffi::CStr, key: C::Key) {
        self.push_file(
            files::UNLINK,
            dir.as_raw_fd(),
            sq::Flags::ASYNC,
            T::flight(key),
            Command {
                address: name.as_ptr() as u64,
                ..Command::default()
            },
        );
    }

    unsafe fn watch(
        self,
        watch: &<Backend as file::raw::Directory>::Watch,
        output: bounded::Value<&mut [MaybeUninit<u8>]>,
        key: C::Key,
    ) {
        self.read(watch.as_fd(), output, 0, sq::Flags::NONE, T::flight(key));
    }
}
