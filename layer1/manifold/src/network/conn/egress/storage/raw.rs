use crate::network::conn::egress::{
    metadata::pool::store::index::Index,
    storage::{Entry, Lease},
};
use crate::network::{conn::Consumed, wire::send::reclaim::Proof};
use dope_core::io::transfer;
use o3::depot::arena::pool;

/// # Safety
/// Retain the whole submitted prefix and its pool until native completion or quiescence.
/// The original prefix starts at head and accounts for the consumed plaintext.
pub(crate) unsafe fn retain<'d, const IOV: usize>(
    buffer: pool::raw::Unique<'_, Entry<'d, IOV>>,
    head: Index<'d>,
    consumed: Consumed,
) -> Lease<'d, IOV> {
    let buffer = buffer.into_raw();
    let entry = buffer.cast::<Entry<'d, IOV>>();
    // SAFETY: the pool value is its first field. Native I/O borrows only the
    // header and vectors; the completion field is exclusively ours.
    unsafe {
        (*entry.as_ptr())
            .completion
            .write((head, consumed.into_len()))
    };
    Lease { buffer }
}

pub(in crate::network::conn) fn release<'d, S: Proof, const IOV: usize>(
    lease: Lease<'d, IOV>,
    sent: transfer::Len,
) -> Option<(Index<'d>, transfer::NonZero)> {
    let entry = lease.buffer.cast::<Entry<'d, IOV>>();
    // SAFETY: the pool value is its first field and this lease owns the initialized completion.
    let done = unsafe { (*entry.as_ptr()).completion.assume_init_ref() };
    let bytes = if S::RETAINS_DIRECT_INPUT {
        sent
    } else {
        done.1
    }
    .nonzero()?;
    Some((done.0, bytes))
}

pub(super) fn recycle<const IOV: usize>(lease: &mut Lease<'_, IOV>) {
    // SAFETY: this is the unique terminal reservation from retain, with no native loan.
    drop(unsafe { pool::raw::Unique::from_raw(lease.buffer) });
}
