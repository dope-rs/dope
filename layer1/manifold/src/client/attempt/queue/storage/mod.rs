use dope_core::driver::route::Identity;
use o3::depot::arena::slab::{self, entries, key::Observation};

use crate::client::attempt;

mod key;
pub(super) mod raw;
pub(super) mod sealed;

pub use key::Key;

type Resident<'a, 'd, T, ID> = slab::raw::Occupied<
    'a,
    sealed::Node<'d, T, ID>,
    attempt::Tag<'d, ID>,
    { u32::MAX },
    entries::Interior,
>;

/// The bounded request and complete physical lookup observation.
#[derive(Debug)]
pub struct Error<Tag, const MAX: u32 = { u32::MAX }> {
    pub key: Key<Tag, MAX>,
    pub observed: Observation<MAX>,
}

impl<'d, ID: Identity> Error<attempt::Tag<'d, ID>> {
    pub(in crate::client) fn is_stale(&self) -> bool {
        match self.observed {
            Observation::Free { .. }
            | Observation::Generation { .. }
            | Observation::Retired { .. } => true,
            Observation::Reserved { actual } => actual != self.key.generation(),
            _ => false,
        }
    }

    pub(in crate::client) fn into_event(self) -> (attempt::Id<'d, ID>, Observation) {
        (attempt::Id { handle: self.key }, self.observed)
    }
}
