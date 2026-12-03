use o3::{buffer, mem};
use std::pin;

use crate::{
    conn::id,
    runtime::{
        endpoint::{Payload, reactor::buffers::Entry},
        mux::handler,
    },
    stream,
    wire::packet::long::retry,
};

/// # Safety
/// `View` retains the exact installed handler within its exclusive pinned borrow.
pub unsafe trait Control<'d, const ID: u8, B: stream::Recv = Vec<u8>>:
    handler::Handler<'d, ID, B, id::Driver<'d>>
{
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    unsafe fn root<'step>(owner: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}

// SAFETY: every variant retains its exact source extent and resident owner.
unsafe impl<Q: buffer::raw::Source> buffer::raw::Source for Payload<Q> {}

// SAFETY: admission consumes the original Retry suffix and allocation together.
unsafe impl<Q> mem::raw::Convert<Payload<Q>> for retry::Suffix {
    fn into(self) -> Payload<Q> {
        Payload::Retry(self)
    }
}

// SAFETY: the pending entry retains the exact stable source through shared access.
unsafe impl<Q: buffer::raw::Source> buffer::raw::Source for Entry<Q> {}

// SAFETY: the transparent entry's original packet, visible range, residency and
// lifetime move unchanged after admission succeeds.
unsafe impl<Q> mem::raw::Convert<Payload<Q>> for Entry<Q> {
    fn into(self) -> Payload<Q> {
        Payload::Pooled(self.packet)
    }
}

// SAFETY: the Vec's source extent and resident allocation move unchanged after admission.
unsafe impl<Q> mem::raw::Convert<Payload<Q>> for Vec<u8> {
    fn into(self) -> Payload<Q> {
        Payload::Owned(self)
    }
}
