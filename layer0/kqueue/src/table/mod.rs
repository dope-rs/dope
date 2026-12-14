pub mod change;
use dope_sys::table::change::Index;

mod slots;
pub use slots::Slots;

/// Exact table or changelist absence while acquiring a descriptor interest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error<I, M> {
    Missing(M),
    Index(Index<I>),
}
