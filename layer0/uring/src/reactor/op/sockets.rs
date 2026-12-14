use dope_sys::io::reactor::submit::Slot;
use std::{cell::Cell, mem};

use dope_sys::io::socket::{
    How,
    option::{Kind, Source as _},
};

use crate::{
    Backend,
    reactor::{op, ring, sq},
};

pub(crate) const CREATE: op::Code = op::Code::new(ring::ffi::SOCKET);

pub(crate) const CONNECT: op::Code = op::Code::new(ring::ffi::CONNECT);

pub(crate) const ACCEPT: op::Code = op::Code::new(ring::ffi::ACCEPT);

pub(crate) const SHUTDOWN: op::Code = op::Code::new(ring::ffi::SHUTDOWN);

pub(crate) const OPTION: op::Code = op::Code::new(ring::ffi::URING_CMD);

pub(crate) fn accept<const MULTI: bool>(file: Slot) -> sq::Entry {
    use crate::reactor::ring::ffi;

    let mut entry = sq::Entry::new(ACCEPT, sq::Descriptor::Fixed(file));
    if MULTI {
        entry.fields().command.priority = ffi::ACCEPT_MULTISHOT;
    }
    entry.fields().index = ffi::FILE_INDEX_ALLOC;
    entry
}

pub(crate) fn shutdown(file: sq::Descriptor, how: How) -> sq::Entry {
    let mut entry = sq::Entry::new(SHUTDOWN, file);
    entry.fields().command.length = how.raw() as u32;
    entry
}

pub(crate) fn set_option(file: Slot, option: Kind, value: &Cell<libc::c_int>) -> sq::Borrowed<'_> {
    sq::Borrowed::new(option_entry(file, option, value.as_ptr()))
}

pub(crate) fn keep_alive(file: Slot) -> sq::Entry {
    const ENABLED: &libc::c_int = &1;
    option_entry(file, Kind::KEEP_ALIVE, ENABLED)
}

fn option_entry(file: Slot, option: Kind, value: *const libc::c_int) -> sq::Entry {
    use crate::reactor::ring::ffi;

    let (level, name) = Backend::option(option);
    let mut pair = [0; 8];
    pair[..4].copy_from_slice(&level.to_ne_bytes());
    pair[4..].copy_from_slice(&name.to_ne_bytes());
    let mut entry = sq::Entry::new(OPTION, sq::Descriptor::Fixed(file));
    let fields = entry.fields();
    fields.command.offset[..4].copy_from_slice(&ffi::SOCKET_SETSOCKOPT.to_ne_bytes());
    fields.command.address = u64::from_ne_bytes(pair);
    fields.index = mem::size_of::<libc::c_int>() as u32;
    fields.address3 = value as u64;
    entry
}
