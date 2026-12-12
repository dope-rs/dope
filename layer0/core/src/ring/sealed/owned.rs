use std::os::fd::OwnedFd;

use dope_sys::{
    engine::ring,
    io::{file, reactor::event::fault},
    ring::cqe::outcome::Returned,
    table::token::host,
};

use crate::ring::{Decoded, NativeFault, NativeKey, NativeSlot, parts::Parts};
use dope_uring::Backend;

/// # Safety
/// This completion uniquely owns its native descriptor result.
pub(super) unsafe fn decode<const ACCEPT: bool, C, F, S, N, H, J>(
    parts: &Parts<C, F>,
) -> Decoded<OwnedFd, C, F, S, N, H, J>
where
    C: ring::Context,
    NativeSlot<C>: TryFrom<u32>,
    F: host::Flight<Key = NativeKey<C>, Fault = NativeFault<C, F, S, N, H, J>>,
    F::Observation: for<'a> From<&'a dope_uring::Observed<C::Token>>,
{
    if ACCEPT {
        if parts.raw.flags.meta().buffer().is_some() {
            return Err(fault::Violation::Result);
        }
    } else {
        parts.plain()?;
    }
    // SAFETY: this is the original unconsumed native result.
    unsafe { <Backend as file::raw::Completion>::open(parts.raw.outcome) }
        .map_err(Returned::invalid)
        .map_err(fault::Violation::Outcome)
}
