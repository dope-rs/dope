use crate::network::conn::egress::{
    metadata::pool::store::index::Index,
    storage::{Entry, Lease},
};
use dope_core::io::transfer;
use o3::depot::arena::pool;

/// # Safety
/// The pool and submitted queue prefix stay live until the lease is retired
/// after native completion or quiescence. The prefix starts at head and spans bytes.
pub(crate) unsafe fn retain<'d, const IOV: usize>(
    buffer: pool::raw::Unique<'_, Entry<'d, IOV>>,
    head: Index<'d>,
    bytes: transfer::Len,
) -> Lease<'d, IOV> {
    let buffer = buffer.into_raw();
    let entry = buffer.cast::<Entry<'d, IOV>>();
    // SAFETY: the pool value is its first field. Native I/O borrows only the
    // header and vectors; the completion field is exclusively ours.
    unsafe { (*entry.as_ptr()).completion.write((head, bytes)) };
    Lease { buffer }
}

pub(super) fn completion<'a, 'd, const IOV: usize>(
    lease: &'a mut Lease<'d, IOV>,
) -> &'a mut (Index<'d>, transfer::Len) {
    let entry = lease.buffer.cast::<Entry<'d, IOV>>();
    // SAFETY: the pool value is its first field. Only the lease can access this
    // initialized field. The native header and iovecs occupy separate fields.
    unsafe { (*entry.as_ptr()).completion.assume_init_mut() }
}

pub(super) fn recycle<const IOV: usize>(lease: &mut Lease<'_, IOV>) {
    // SAFETY: this is the unique terminal reservation from retain, with no native loan.
    drop(unsafe { pool::raw::Unique::from_raw(lease.buffer) });
}
