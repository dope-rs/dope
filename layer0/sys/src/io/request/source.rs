use crate::io::request::Context;

/// Selects native requests and converts their proven input representations.
pub trait Source<C: Context> {
    type Target;
    fn target(slot: C::Target) -> Self::Target;
}
