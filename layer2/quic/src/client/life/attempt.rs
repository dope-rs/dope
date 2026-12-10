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
        mut backoff: &impl client::Backoff,
        restart: bool,
        seen: time::Instant,
    ) -> Result<(client::AttemptState, time::Instant), Failure> {
        let attempt = self.id();
        let (next, delay) = Identity::scope_mut(&mut backoff, |scope, backoff| {
            client::RetryScope::new(scope, attempt, self.attempt.ordinal, restart)
                .map(|retry| (retry.next_state(), backoff.retry_after(retry)))
        })
        .map_err(|cause| Failure::Exhausted { attempt, cause })?;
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
