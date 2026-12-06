use crate::client::protocol;
use std::pin;

mod life;
pub(in crate::client) use life::{Endpoint, Store};

/// Custom control construction from the exact installed protocol loan.
pub trait Control<'d>: protocol::Protocol<'d> + Sized {
    type View<'step>
    where
        Self: 'step,
        'd: 'step;

    /// # Safety
    /// The pinned protocol belongs to this exact installed dialer.
    unsafe fn root<'step>(protocol: pin::Pin<&'step mut Self>) -> Self::View<'step>
    where
        'd: 'step;
}
