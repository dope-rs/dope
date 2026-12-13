use std::os::fd::BorrowedFd;

use dope_sys::{
    engine::admit::{self, Issued},
    io::{
        file::{self, File as _, metadata::Metadata},
        reactor::complete::{self, Vacancy as _},
        socket::{self, addr, msg},
    },
    memory::buffer,
};

use o3::{
    buffer::{bytes::bounded::Value, write},
    mem::slot,
};

use crate::{
    Backend, Unsupported,
    file::Options,
    ring::{Slot, event::Event, queue::Vacancy},
    sealed::{Peer, sync_data},
};

type Input<'a> = Value<&'a [u8]>;
type Output<'a> = Value<&'a mut write::Output>;

impl<C, T, L> admit::Retain<C> for Vacancy<'_, T, L>
where
    C: admit::Context<Native = Backend, Key = T>,
    T: complete::Token,
    L: buffer::Receive,
{
    fn send(issued: Issued<Self, T, (Slot, Input<'_>)>) {
        let (vacancy, key, slot, write) = socket::Pending::from_bytes(issued);
        vacancy
            .state
            .write()
            .send(key.encode() as usize, slot, write, vacancy.vacant);
    }

    fn send_fd(issued: Issued<Self, T, (Unsupported, BorrowedFd<'_>, Input<'_>)>) {
        match issued.as_ref().0 {}
    }

    fn send_msg(issued: Issued<Self, T, (Slot, msg::Message<'_>)>) {
        let (vacancy, key, slot, write) = socket::Pending::from_message(issued);
        vacancy
            .state
            .write()
            .send(key.encode() as usize, slot, write, vacancy.vacant);
    }

    fn accept(issued: Issued<Self, T, (Slot, &mut addr::Storage)>) {
        let (vacancy, key, (listener, peer)) = issued.into_parts();
        peer.prepare();
        let peer = Peer(peer.into());
        vacancy
            .state
            .read()
            .accept_one(key.encode() as usize, listener, peer, vacancy.vacant);
    }

    fn send_msg_fd(issued: Issued<Self, T, (Unsupported, BorrowedFd<'_>, msg::Message<'_>)>) {
        match issued.as_ref().0 {}
    }

    fn poll_fd(issued: Issued<Self, T, (Unsupported, BorrowedFd<'_>)>) {
        match issued.as_ref().0 {}
    }

    fn recv_fd(issued: Issued<Self, T, (Unsupported, BorrowedFd<'_>)>) {
        match issued.as_ref().0 {}
    }

    fn shutdown_fd(issued: Issued<Self, T, (Unsupported, BorrowedFd<'_>)>) {
        match issued.as_ref().0 {}
    }

    fn open(issued: Issued<Self, T, (BorrowedFd<'_>, &std::ffi::CStr, &Options)>) {
        let (vacancy, key, (dir, path, options)) = issued.into_parts();
        vacancy.vacant.push(Event::opened(
            key,
            Backend::open_at(dir, path, options.flags, options.mode),
        ));
    }

    fn read_at(issued: Issued<Self, T, (BorrowedFd<'_>, Output<'_>, file::Offset)>) {
        let (vacancy, key, (fd, output, offset)) = issued.into_parts();
        vacancy.vacant.push(Event::bytes(
            key,
            offset.read_count::<Backend, _>(fd, output),
        ));
    }

    fn write_at(issued: Issued<Self, T, (BorrowedFd<'_>, Input<'_>, file::Offset)>) {
        let (vacancy, key, (fd, input, offset)) = issued.into_parts();
        vacancy
            .vacant
            .push(Event::bytes(key, Backend::write_at(fd, input, offset)));
    }

    fn metadata(issued: Issued<Self, T, (BorrowedFd<'_>, slot::Vacant<'_, Metadata>)>) {
        let (vacancy, key, (fd, output)) = issued.into_parts();
        let result = Backend::metadata(fd).map(|value| {
            output.insert(value).detach();
        });
        vacancy.vacant.push(Event::sync(key, result));
    }

    fn sync(issued: Issued<Self, T, (BorrowedFd<'_>, file::Sync)>) {
        let (vacancy, key, (fd, mode)) = issued.into_parts();
        let result = match mode {
            file::Sync::Data => sync_data(fd),
            file::Sync::All => Backend::sync(fd),
        };
        vacancy.vacant.push(Event::sync(key, result));
    }

    fn rename(issued: Issued<Self, T, (BorrowedFd<'_>, &std::ffi::CStr, &std::ffi::CStr)>) {
        let (vacancy, key, (dir, old, new)) = issued.into_parts();
        vacancy
            .vacant
            .push(Event::sync(key, Backend::rename_at(dir, old, new)));
    }

    fn unlink(issued: Issued<Self, T, (BorrowedFd<'_>, &std::ffi::CStr)>) {
        let (vacancy, key, (dir, name)) = issued.into_parts();
        vacancy
            .vacant
            .push(Event::sync(key, Backend::unlink_at(dir, name)));
    }

    fn watch(issued: Issued<Self, T, (&Unsupported, Output<'_>)>) {
        match *issued.as_ref().0 {}
    }
}
