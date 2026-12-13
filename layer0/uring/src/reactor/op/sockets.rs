use std::{cell::Cell, mem, ptr};

use dope_sys::io::socket::{
    How, msg,
    option::{Kind, Source as _},
};

use crate::{
    Backend,
    reactor::{
        op::{self, messages},
        ring, sq,
    },
};

pub(crate) const CREATE: op::Code = op::Code::new(ring::ffi::SOCKET);

pub(crate) const CONNECT: op::Code = op::Code::new(ring::ffi::CONNECT);

pub(crate) const ACCEPT: op::Code = op::Code::new(ring::ffi::ACCEPT);

pub(crate) const SHUTDOWN: op::Code = op::Code::new(ring::ffi::SHUTDOWN);

pub(crate) const OPTION: op::Code = op::Code::new(ring::ffi::URING_CMD);

pub(crate) fn accept<const DIRECT: bool, const MULTI: bool>(file: sq::Fixed) -> sq::Entry {
    use crate::reactor::ring::ffi;

    let mut entry = sq::Entry::new(ACCEPT, sq::Descriptor::Fixed(file));
    if MULTI {
        entry.fields().command.priority = ffi::ACCEPT_MULTISHOT;
    }
    if DIRECT {
        entry.fields().index = ffi::FILE_INDEX_ALLOC;
    } else {
        entry.fields().command.options = libc::SOCK_CLOEXEC as u32;
    }
    entry
}

pub(crate) fn shutdown(file: sq::Descriptor, how: How) -> sq::Entry {
    let mut entry = sq::Entry::new(SHUTDOWN, file);
    entry.fields().command.length = how.raw() as u32;
    entry
}

pub(crate) fn send_msg(file: sq::Descriptor, message: msg::Message<'_>) -> sq::Entry {
    output(
        messages::SEND,
        file,
        ptr::from_ref(message.header()) as u64,
        1,
    )
}

fn output(op: op::Code, file: sq::Descriptor, address: u64, length: u32) -> sq::Entry {
    let mut entry = sq::Entry::new(op, file);
    let fields = entry.fields();
    fields.command.address = address;
    fields.command.length = length;
    fields.command.options = libc::MSG_NOSIGNAL.unsigned_abs();
    entry
}

pub(crate) fn set_option(
    file: sq::Fixed,
    option: Kind,
    value: &Cell<libc::c_int>,
) -> sq::Borrowed<'_> {
    sq::Borrowed::new(option_entry(file, option, value.as_ptr()))
}

pub(crate) fn keep_alive(file: sq::Fixed) -> sq::Entry {
    const ENABLED: &libc::c_int = &1;
    option_entry(file, Kind::KEEP_ALIVE, ENABLED)
}

fn option_entry(file: sq::Fixed, option: Kind, value: *const libc::c_int) -> sq::Entry {
    use crate::reactor::ring::ffi;

    let (level, name) = Backend::option(option);
    let mut entry = command(file, ffi::SOCKET_SETSOCKOPT, level, name);
    let fields = entry.fields();
    fields.index = mem::size_of::<libc::c_int>() as u32;
    fields.address3 = value as u64;
    entry
}

pub(crate) fn peer_uid<const N: usize>(
    file: sq::Fixed,
    output: &[Cell<libc::c_int>; N],
) -> sq::Borrowed<'_> {
    const {
        assert!(N >= 3);
        assert!(mem::size_of::<libc::ucred>() == 3 * mem::size_of::<libc::c_int>());
        assert!(mem::align_of::<libc::ucred>() == mem::align_of::<libc::c_int>());
        assert!(mem::offset_of!(libc::ucred, uid) == mem::size_of::<libc::c_int>());
        assert!(mem::size_of::<libc::uid_t>() == mem::size_of::<u32>());
    }
    let mut entry = command(
        file,
        ring::ffi::SOCKET_GETSOCKOPT,
        libc::SOL_SOCKET,
        libc::SO_PEERCRED,
    );
    entry.fields().index = mem::size_of::<libc::ucred>() as u32;
    entry.fields().address3 = ptr::from_ref(output) as u64;
    sq::Borrowed::new(entry)
}

fn command(file: sq::Fixed, command: u32, level: libc::c_int, name: libc::c_int) -> sq::Entry {
    let mut pair = [0; 8];
    pair[..4].copy_from_slice(&level.to_ne_bytes());
    pair[4..].copy_from_slice(&name.to_ne_bytes());
    let mut entry = sq::Entry::new(OPTION, sq::Descriptor::Fixed(file));
    let fields = entry.fields();
    fields.command.offset[..4].copy_from_slice(&command.to_ne_bytes());
    fields.command.address = u64::from_ne_bytes(pair);
    entry
}
