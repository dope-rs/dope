use std::time;

use dope_sys::io::reactor::ready::{self, Backend as _};
use o3::mem::quota;

use crate::reactor::{
    CAPACITY, Engine,
    turn::lanes::{Change, Completion},
};

mod dispatch;

/// # Safety
/// Registered storage and kernel identities remain valid for this driver's flights.
pub(in crate::reactor) unsafe fn poll<'a, C, Tag>(
    backend: &'a mut Engine<C>,
    quota: &quota::Shared<'_, Tag>,
    span: Option<time::Duration>,
    changes: usize,
    done: usize,
) -> Result<bool, <Engine<C> as ready::Backend<C>>::Failure>
where
    C: ready::Driver<Context: ready::raw::Decode + 'a>,
{
    let mut edits = quota.lease_up_to::<(Tag, Change)>(changes.min(backend.change_len()));
    let cap = done
        .min(quota.remaining())
        .min(backend.available())
        .min(CAPACITY);
    let mut done = quota.lease_up_to::<(Tag, Completion)>(cap);
    unsafe { ready::raw::Poll::wait(backend, span, &mut edits, &mut done) }?;
    // A zero cap leaves readiness unobserved; a full batch may retain more.
    Ok(cap == 0 || done.remaining() == 0)
}
