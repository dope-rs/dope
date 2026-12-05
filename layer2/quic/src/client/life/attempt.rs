use o3::base::cell::region::Identity;

use dope::core::driver::schedule::clock;

use crate::{
    client::{self, protocol::Failure},
    conn::{self, id},
};
use std::time;

/// One configured slot and its current attempt.
#[must_use]
pub(in crate::client) struct Attempt {
    pub(super) domain: id::Domain,
    pub(in crate::client) slot: client::SlotId,
    pub(super) attempt: client::AttemptState,
}

impl Attempt {
    pub(super) fn retry<B: client::Backoff>(
        &self,
        backoff: &B,
        scope: Identity<'_>,
        restart: bool,
        seen: time::Instant,
    ) -> Result<(client::AttemptState, time::Instant), Failure> {
        let attempt = self.attempt.id(self.domain, self.slot);
        let next = self
            .attempt
            .try_next(restart)
            .map_err(|cause| Failure::Exhausted { attempt, cause })?;
        let delay = backoff.retry_after(next.retry_scope(scope.reborrow(), self.domain, self.slot));
        let at = conn::Timing::try_deadline(seen, delay)
            .map_err(|cause| Failure::Timing { attempt, cause })?;
        Ok((next.state(), at))
    }

    pub(in crate::client) fn scope<'scope, 'd>(
        &self,
        brand: Identity<'scope>,
        started: clock::Moment<'d>,
    ) -> client::AttemptScope<'scope, 'd> {
        self.attempt.scope(brand, self.domain, self.slot, started)
    }
}
