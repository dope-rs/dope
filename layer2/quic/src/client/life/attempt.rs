use crate::{
    client::{self, protocol::Failure},
    conn::{self, id},
};
use dope::core::driver::schedule::clock;
use o3::{base::cell::region::Identity, depot::queue::links};
use std::time;

/// One configured slot and its current attempt.
#[must_use]
pub(in crate::client) struct Attempt {
    pub(in crate::client) domain: id::Domain,
    pub(in crate::client) index: links::Index,
    pub(in crate::client) attempt: client::AttemptState,
}

impl Attempt {
    pub(in crate::client) fn id(&self) -> client::AttemptId {
        self.attempt
            .id(self.domain, client::SlotId::from_index(self.index.raw()))
    }

    pub(in crate::client) fn retry(
        &self,
        backoff: &impl client::Backoff,
        scope: Identity<'_>,
        restart: bool,
        seen: time::Instant,
    ) -> Result<(client::AttemptState, time::Instant), Failure> {
        let attempt = self.id();
        let retry =
            client::RetryScope::new(scope.reborrow(), attempt, self.attempt.ordinal, restart)
                .map_err(|cause| Failure::Exhausted { attempt, cause })?;
        let next = retry.next_state();
        let delay = backoff.retry_after(retry);
        let at = conn::Timing::try_deadline(seen, delay)
            .map_err(|cause| Failure::Timing { attempt, cause })?;
        Ok((next, at))
    }

    pub(in crate::client) fn scope<'scope, 'd>(
        &self,
        brand: Identity<'scope>,
        started: clock::Moment<'d>,
    ) -> client::AttemptScope<'scope, 'd> {
        client::AttemptScope {
            id: self.id(),
            ordinal: self.attempt.ordinal,
            started_at: started,
            _brand: brand,
        }
    }
}
