use crate::tls::Cursor;
use dope::core::io::transfer;
use o3::buffer;
use std::num::NonZero;

mod spec;
mod storage;
pub use storage::Storage;
pub(in crate::tls) use storage::Vacant;

/// # Safety
/// The cursor retains exactly `used + left.get()` initialized bytes.
unsafe fn advance<'a>(
    cursor: &'a mut Cursor<'_>,
    used: usize,
    left: NonZero<usize>,
) -> transfer::View<'a, true> {
    let input = unsafe { buffer::raw::Input::from_parts(cursor, (used, left)) };
    transfer::View::from_chunk(buffer::raw::Chunk::advance_tail(input))
}
