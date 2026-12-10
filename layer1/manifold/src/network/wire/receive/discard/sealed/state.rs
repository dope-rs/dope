use dope_core::io::{transfer, transfer::Length as _};
use o3::buffer;

/// Remaining raw-prefix discard owned by one connection.
pub struct State {
    pub(in crate::network::wire::receive::discard) remaining: Option<transfer::NonZero>,
}

impl State {
    pub(in crate::network::wire::receive::discard) fn consume(
        &mut self,
        bytes: &mut crate::Received<'_>,
        limit: transfer::NonZero,
    ) -> Option<bool> {
        let len = bytes.len();
        if let Some(left) = transfer::Len::from_nonzero(limit).checked_sub(len) {
            // SAFETY: the empty range is valid for this exact owner.
            buffer::raw::Store::project(unsafe { buffer::raw::Input::from_parts(bytes, 0..0) });
            self.remaining = left.nonzero();
            Some(left.is_zero())
        } else {
            // SAFETY: the bounded discard is a strict prefix of this exact owner.
            let prefix = unsafe {
                buffer::raw::Input::from(bytes)
                    .prefix::<{ transfer::MAX_BYTES as u32 }>(0, limit.into_nonzero())
            };
            prefix.commit();
            self.remaining = None;
            None
        }
    }
}
