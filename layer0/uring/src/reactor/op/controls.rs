use std::os::fd::AsRawFd;

use dope_sys::engine::register;

use crate::reactor::{op, ring, sq};

pub(crate) const POLL: op::Code = op::Code::new(ring::ffi::POLL_ADD);
pub(crate) const CANCEL: op::Code = op::Code::new(ring::ffi::ASYNC_CANCEL);

pub(crate) fn poll<const MULTI: bool>(source: register::Source<'_>) -> sq::Borrowed<'_> {
    const ROTATE: u32 = if u16::from_ne_bytes([1, 0]) == 1 {
        0
    } else {
        16
    };

    let mut entry = sq::Entry::new(POLL, sq::Descriptor::File(source.as_raw_fd()));
    let fields = entry.fields();
    if MULTI {
        fields.command.length = 1;
    }
    let interest = match source.interest {
        register::Interest::Readable => libc::POLLIN,
        register::Interest::Closed => libc::POLLRDHUP,
    };
    fields.command.options = u32::from(interest.unsigned_abs()).rotate_left(ROTATE);
    sq::Borrowed::new(entry)
}
