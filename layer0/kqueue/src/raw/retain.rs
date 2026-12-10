use std::{convert::Infallible, mem::MaybeUninit, os::fd::BorrowedFd};

use dope_sys::{
    engine::admit,
    io::{
        self,
        file::{self, File as _},
        reactor::{complete::Vacancy, ready, retry},
        request,
        socket::addr,
    },
};

use o3::buffer::bytes::{self, bounded::Value};

use crate::{
    Backend, Key, Slot, Unsupported, output,
    reactor::{Guard, State, entry::event::Event},
    store::buffer::Buffer,
};

impl<'a, C, V> admit::raw::Retain<C> for Guard<'a, State<C>, V>
where
    C: ready::Driver + admit::Context<Native = Backend, Key = Key<C>>,
    V: Vacancy<Event = Event<C, Buffer>>,
    C::Inputs: request::Context<Target = Slot<C>>,
{
    unsafe fn send(
        self,
        slot: Slot<C>,
        input: bytes::Prefix<'_, { i32::MAX as usize }>,
        key: Key<C>,
    ) {
        use retry::raw::Send as _;
        let write = output::Data::bytes(input);
        // SAFETY: the host retains the bytes through completion or quiescence.
        unsafe { self.state.write().send(key, slot, write, self.vacant) };
    }

    unsafe fn send_fd(
        self,
        permit: Unsupported,
        _: BorrowedFd<'_>,
        _: bytes::Prefix<'_, { i32::MAX as usize }>,
        _: Key<C>,
    ) {
        match permit {}
    }

    unsafe fn send_msg<'r>(self, slot: Slot<C>, message: impl io::raw::Message<'r>, key: Key<C>) {
        use retry::raw::Send as _;
        let write = output::Data::message(message.header());
        // SAFETY: the host retains the message and its complete input graph.
        unsafe { self.state.write().send(key, slot, write, self.vacant) };
    }

    unsafe fn accept(self, listener: Slot<C>, peer: &mut addr::Storage, key: Key<C>) {
        peer.prepare();
        self.state
            .read()
            .accept_one(key, listener, peer, self.vacant);
    }

    unsafe fn connect(self, slot: Slot<C>, address: addr::Addr<'_>, key: Key<C>) {
        self.state.write().connect(key, slot, address, self.vacant);
    }

    unsafe fn submit(self, request: Unsupported, _: Key<C>) {
        match request {}
    }

    unsafe fn open(
        self,
        dir: BorrowedFd<'_>,
        path: &std::ffi::CStr,
        options: &crate::file::Options,
        key: Key<C>,
    ) {
        self.vacant.push(Event::opened(
            key,
            Backend::open_at(dir, path, options.flags, options.mode),
        ));
    }

    unsafe fn read_at(
        self,
        fd: BorrowedFd<'_>,
        output: Value<&mut [MaybeUninit<u8>]>,
        offset: file::Offset,
        key: Key<C>,
    ) {
        self.vacant.push(Event::read(
            key,
            offset.read_count::<Backend, _>(fd, output),
        ));
    }

    unsafe fn write_at(
        self,
        fd: BorrowedFd<'_>,
        input: bytes::Prefix<'_, { i32::MAX as usize }>,
        offset: file::Offset,
        key: Key<C>,
    ) {
        self.vacant
            .push(Event::write(key, Backend::write_at(fd, input, offset)));
    }

    unsafe fn metadata(self, fd: BorrowedFd<'_>, output: &mut crate::raw::Metadata, key: Key<C>) {
        let result = Backend::metadata(fd).map(|value| output.write(value));
        self.vacant.push(Event::sync(key, result));
    }

    unsafe fn sync(self, fd: BorrowedFd<'_>, mode: file::Sync, key: Key<C>) {
        let result = match mode {
            file::Sync::Data => crate::raw::sync_data(fd),
            file::Sync::All => Backend::sync(fd),
        };
        self.vacant.push(Event::sync(key, result));
    }

    unsafe fn rename(
        self,
        dir: BorrowedFd<'_>,
        old: &std::ffi::CStr,
        new: &std::ffi::CStr,
        key: Key<C>,
    ) {
        self.vacant
            .push(Event::sync(key, Backend::rename_at(dir, old, new)));
    }

    unsafe fn unlink(self, dir: BorrowedFd<'_>, name: &std::ffi::CStr, key: Key<C>) {
        self.vacant
            .push(Event::sync(key, Backend::unlink_at(dir, name)));
    }

    unsafe fn watch(self, watch: &Infallible, _: Value<&mut [MaybeUninit<u8>]>, _: Key<C>) {
        match *watch {}
    }
}
