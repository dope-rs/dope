use dope_core::io::transfer;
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
        let left = buffer::raw::Input::from(bytes)
            .discard(transfer::Len::from_nonzero(limit).into())
            .map(transfer::Len::from);
        self.remaining = left.and_then(transfer::Len::nonzero);
        left.map(transfer::Len::is_zero)
    }
}
