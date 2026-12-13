use std::os::fd::AsRawFd;

use dope_sys::engine::register;

use crate::reactor::{op, ring, sq};

pub(crate) const POLL: op::Code = op::Code::new(ring::ffi::POLL_ADD);
pub(crate) const CANCEL: op::Code = op::Code::new(ring::ffi::ASYNC_CANCEL);

pub(crate) const fn options(interest: register::Interest) -> u32 {
    const ROTATE: u32 = if u16::from_ne_bytes([1, 0]) == 1 {
        0
    } else {
        16
    };

    let mask = match interest {
        register::Interest::Readable => libc::POLLIN,
        register::Interest::Closed => libc::POLLRDHUP,
    };
    (mask.unsigned_abs() as u32).rotate_left(ROTATE)
}

pub(crate) fn poll<const MULTI: bool>(source: register::Source<'_>) -> sq::Borrowed<'_> {
    let mut entry = sq::Entry::new(POLL, sq::Descriptor::File(source.as_raw_fd()));
    let fields = entry.fields();
    if MULTI {
        fields.command.length = 1;
    }
    fields.command.options = options(source.interest);
    sq::Borrowed::new(entry)
}
