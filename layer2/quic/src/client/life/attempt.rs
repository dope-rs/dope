use crate::{
    client::{self, protocol::Failure},
    conn::{self, id},
};
use o3::{base::cell::region, depot::queue::links};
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
        restart: bool,
        seen: time::Instant,
    ) -> Result<(client::AttemptState, time::Instant), Failure> {
        let next = self
            .attempt
            .next(restart)
            .map_err(|cause| Failure::Exhausted {
                attempt: self.id(),
                cause,
            })?;
        let at = conn::Timing::try_deadline(seen, backoff.retry_after(next.ordinal)).map_err(
            |cause| Failure::Timing {
                attempt: self.id(),
                cause,
            },
        )?;
        Ok((next, at))
    }

    pub(in crate::client) fn scope<'scope>(
        &self,
        seed: region::Seed<'scope>,
    ) -> client::AttemptScope<'scope> {
        client::AttemptScope {
            id: self.id(),
            _brand: seed.token().proof(),
        }
    }
}
