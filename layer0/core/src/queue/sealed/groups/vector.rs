use std::ptr;

/// an empty message header
pub(in crate::queue::sealed) const EMPTY: libc::msghdr = libc::msghdr {
    msg_name: ptr::null_mut(),
    msg_namelen: 0,
    msg_iov: ptr::null_mut(),
    msg_iovlen: 0,
    msg_control: ptr::null_mut(),
    msg_controllen: 0,
    msg_flags: 0,
};

pub(in crate::queue::sealed) struct Vector<const P: usize> {
    head: libc::msghdr,
    parts: [libc::iovec; P],
    pub(in crate::queue::sealed) bytes: usize,
}

impl<const P: usize> Vector<P> {
    pub(in crate::queue::sealed) const BLANK: Self = Self {
        head: EMPTY,
        parts: [libc::iovec {
            iov_base: ptr::null_mut(),
            iov_len: 0,
        }; P],
        bytes: 0,
    };

    pub(in crate::queue::sealed) fn fill(
        &mut self,
        spans: impl Iterator<Item = *const [u8]>,
    ) -> &mut libc::msghdr {
        let mut free = self.parts.iter_mut();
        let mut last: Option<&mut libc::iovec> = None;
        for span in spans.filter(|span| !span.is_empty()) {
            span.expose_provenance();
            let base = span.cast_mut().cast();
            if let Some(part) = &mut last
                && part.iov_base.wrapping_byte_add(part.iov_len) == base
            {
                part.iov_len += span.len();
                continue;
            }
            let Some(part) = free.next() else {
                use dope_sys::kernel::raw::Native;
                Native::invalid(format_args!("more than {P} vectors"));
            };
            part.iov_base = base;
            part.iov_len = span.len();
            last = Some(part);
        }
        self.head.msg_iovlen = (P - free.len()) as _;
        self.head.msg_iov = self.parts.as_mut_ptr();
        &mut self.head
    }
}
