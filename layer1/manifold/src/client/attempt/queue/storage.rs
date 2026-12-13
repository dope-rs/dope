use dope_core::driver::route::Identity;
use o3::depot::arena::slab::key::Observation;

use crate::client::{AttemptError, attempt};

pub(in crate::client) fn is_stale<ID: Identity>(error: &AttemptError<'_, ID>) -> bool {
    match error.error() {
        Observation::Free { .. } | Observation::Generation { .. } | Observation::Retired { .. } => {
            true
        }
        Observation::Reserved { actual } => *actual != error.value().generation(),
        _ => false,
    }
}

pub(in crate::client) fn into_event<'d, ID: Identity>(
    error: AttemptError<'d, ID>,
) -> (attempt::Id<'d, ID>, Observation) {
    let (handle, observed) = error.into_parts();
    (attempt::Id { handle }, observed)
}
