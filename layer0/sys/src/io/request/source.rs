use crate::io::{reactor::submit::Target, request::Context};

/// Selects native requests and converts their proven input representations.
pub trait Source<C: Context> {
    type Target: Target;

    fn target(slot: C::Target) -> Self::Target {
        Self::Target::from_le(slot.into())
    }
}
