use crate::{kernel, socket};
use std::{io, num, os::fd};

/// one native message header over caller-owned extents
#[repr(transparent)]
pub struct Message(libc::msghdr);

/// what a header points to
pub struct View<'a> {
    pub to: Option<socket::Addr<'a>>,
    pub width: Option<num::NonZeroU16>,
    pub parts: &'a [io::IoSlice<'a>],
}

impl Message {
    pub fn send(&self, file: fd::BorrowedFd<'_>) -> Result<crate::Count, kernel::Error> {
        loop {
            use crate::{
                kernel::{
                    pending,
                    sealed::{plain::sendmsg, transfer},
                },
                socket::QUIET,
            };
            use std::task::Poll;
            if let Poll::Ready(done) = pending(transfer(sendmsg(file, self, QUIET))) {
                return done;
            }
        }
    }

    pub fn view(&self) -> Result<View<'_>, kernel::Error> {
        use crate::socket::msg::Segment;
        let head = &self.0;
        // SAFETY: a header is borrowed no longer than the memory it points to
        let (name, control, parts) = unsafe {
            use std::ptr::slice_from_raw_parts;
            let name = slice_from_raw_parts(head.msg_name.cast::<u8>(), head.msg_namelen as usize);
            let control = head.msg_control.cast::<u8>();
            let control = slice_from_raw_parts(control, head.msg_controllen as _);
            let parts = slice_from_raw_parts(head.msg_iov.cast(), head.msg_iovlen as _);
            (name.as_ref(), control.as_ref(), parts.as_ref())
        };
        Ok(View {
            to: name.map(socket::Addr::lent).transpose()?,
            width: control.map(Segment::parse).transpose()?,
            parts: parts.unwrap_or_default(),
        })
    }
}
