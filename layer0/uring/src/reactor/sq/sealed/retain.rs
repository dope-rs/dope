use std::{
    mem::size_of,
    os::fd::{AsFd, AsRawFd, BorrowedFd},
    ptr,
};

use dope_sys::{
    engine::{
        admit::{self, Context, Issued},
        register::Interest,
    },
    io::{
        file::{self, native},
        reactor::complete,
        socket::{accept::Batch, addr, msg},
    },
};
use o3::{
    buffer::{bytes::bounded::Value, write},
    mem::slot,
};

use crate::{
    Backend,
    reactor::{
        buffers::GROUP,
        op::{controls, files, sockets},
        sq::{self, entry::Command},
        types::OpenHow,
    },
};

type Input<'a> = Value<&'a [u8]>;
type Permit = <Backend as Batch>::Permit;
type Output<'a> = Value<&'a mut write::Output>;

impl<C, T> admit::Retain<C> for sq::Vacancy<'_, T>
where
    C: Context<Native = Backend, Key = T>,
    T: complete::Token,
{
    fn send(issued: Issued<Self, T, (sq::Fixed, Input<'_>)>) {
        let (vacancy, key, (slot, input)) = issued.into_parts();
        vacancy.push_send(sq::Descriptor::Fixed(slot), input, key);
    }

    fn send_fd(issued: Issued<Self, T, (Permit, BorrowedFd<'_>, Input<'_>)>) {
        let (vacancy, key, (_, fd, input)) = issued.into_parts();
        vacancy.push_send(fd.into(), input, key);
    }

    fn send_msg(issued: Issued<Self, T, (sq::Fixed, msg::Message<'_>)>) {
        let (vacancy, key, (slot, message)) = issued.into_parts();
        vacancy.push_msg(sq::Descriptor::Fixed(slot), message, key);
    }

    fn send_msg_fd(issued: Issued<Self, T, (Permit, BorrowedFd<'_>, msg::Message<'_>)>) {
        let (vacancy, key, (_, fd, message)) = issued.into_parts();
        vacancy.push_msg(fd.into(), message, key);
    }

    fn accept(issued: Issued<Self, T, (sq::Fixed, &mut addr::Storage)>) {
        let (vacancy, key, (listener, peer)) = issued.into_parts();
        let (address, length) = peer.prepare();
        let mut entry = sockets::accept::<false>(listener);
        let fields = entry.fields();
        fields.command.address = ptr::from_mut(address) as u64;
        fields.command.offset = (ptr::from_mut(length) as u64).to_ne_bytes();
        vacancy.push(entry, key);
    }

    fn poll_fd(issued: Issued<Self, T, (Permit, BorrowedFd<'_>)>) {
        let (vacancy, key, (_, fd)) = issued.into_parts();
        let command = Command {
            options: controls::options(Interest::Readable),
            ..Command::default()
        };
        vacancy.push_file(
            controls::POLL,
            fd.as_raw_fd(),
            sq::Flags::NONE,
            key,
            command,
        );
    }

    fn recv_fd(issued: Issued<Self, T, (Permit, BorrowedFd<'_>)>) {
        let (vacancy, key, (_, fd)) = issued.into_parts();
        vacancy.push(sq::Entry::recv::<GROUP>(fd.into()), key);
    }

    fn shutdown_fd(issued: Issued<Self, T, (Permit, BorrowedFd<'_>)>) {
        let (vacancy, key, (_, fd)) = issued.into_parts();
        vacancy.shut_write(fd.into(), key);
    }

    fn open(issued: Issued<Self, T, (BorrowedFd<'_>, &std::ffi::CStr, &OpenHow)>) {
        let (vacancy, key, (dir, path, options)) = issued.into_parts();
        vacancy.push_file(
            files::OPEN,
            dir.as_raw_fd(),
            sq::Flags::NONE,
            key,
            Command {
                address: path.as_ptr() as u64,
                length: size_of::<OpenHow>() as u32,
                offset: (ptr::from_ref(options) as u64).to_ne_bytes(),
                ..Command::default()
            },
        );
    }

    fn read_at(issued: Issued<Self, T, (BorrowedFd<'_>, Output<'_>, file::Offset)>) {
        let (vacancy, key, (fd, output, offset)) = issued.into_parts();
        vacancy.read(fd, output, offset.get(), sq::Flags::ASYNC, key);
    }

    fn write_at(issued: Issued<Self, T, (BorrowedFd<'_>, Input<'_>, file::Offset)>) {
        let (vacancy, key, (fd, input, offset)) = issued.into_parts();
        let input = input.as_slice();
        vacancy.push_file(
            files::WRITE,
            fd.as_raw_fd(),
            sq::Flags::ASYNC,
            key,
            Command {
                address: input.as_ptr() as u64,
                length: input.len() as u32,
                offset: offset.get().to_ne_bytes(),
                ..Command::default()
            },
        );
    }

    fn metadata(issued: Issued<Self, T, (BorrowedFd<'_>, slot::Vacant<'_, libc::statx>)>) {
        let (vacancy, key, (fd, mut output)) = issued.into_parts();
        vacancy.push_file(
            files::METADATA,
            fd.as_raw_fd(),
            sq::Flags::ASYNC,
            key,
            Command {
                address: c"".as_ptr() as u64,
                length: Backend::STATX,
                offset: (output.as_mut_ptr() as u64).to_ne_bytes(),
                options: libc::AT_EMPTY_PATH as u32,
                ..Command::default()
            },
        );
    }

    fn sync(issued: Issued<Self, T, (BorrowedFd<'_>, file::Sync)>) {
        let (vacancy, key, (fd, mode)) = issued.into_parts();
        vacancy.push_file(
            files::SYNC,
            fd.as_raw_fd(),
            sq::Flags::ASYNC,
            key,
            Command {
                options: mode as u32,
                ..Command::default()
            },
        );
    }

    fn rename(issued: Issued<Self, T, (BorrowedFd<'_>, &std::ffi::CStr, &std::ffi::CStr)>) {
        let (vacancy, key, (dir, old, new)) = issued.into_parts();
        let dir = dir.as_raw_fd();
        vacancy.push_file(
            files::RENAME,
            dir,
            sq::Flags::ASYNC,
            key,
            Command {
                address: old.as_ptr() as u64,
                length: dir as u32,
                offset: (new.as_ptr() as u64).to_ne_bytes(),
                ..Command::default()
            },
        );
    }

    fn unlink(issued: Issued<Self, T, (BorrowedFd<'_>, &std::ffi::CStr)>) {
        let (vacancy, key, (dir, name)) = issued.into_parts();
        vacancy.push_file(
            files::UNLINK,
            dir.as_raw_fd(),
            sq::Flags::ASYNC,
            key,
            Command {
                address: name.as_ptr() as u64,
                ..Command::default()
            },
        );
    }

    fn watch(issued: Issued<Self, T, (&<Backend as native::Dir>::Watch, Output<'_>)>) {
        let (vacancy, key, (watch, output)) = issued.into_parts();
        vacancy.read(watch.as_fd(), output, 0, sq::Flags::NONE, key);
    }
}
