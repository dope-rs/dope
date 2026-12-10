use crate::reply::{
    self,
    retain::{Bytes, Values, grant::amounts, pool},
    usage::{self, Acquire, amount},
};

/// Payload credits held separately from arriving rows until the owner is dropped.
/// The caller owns the matching byte storage and protocol-value records.
#[must_use = "dropping the reservation returns its payload credits"]
pub struct Reservation<'arena, 'region> {
    lanes: &'arena pool::Lanes<'region>,
    index: reply::raw::LaneIndex,
    amount: amounts::Failure,
}

impl<'arena, 'region> Reservation<'arena, 'region> {
    pub fn try_new<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>(
        lane: reply::raw::Lane<'arena, 'region, D, A, E, K, ONE, KINDS>,
        usage: usage::Usage,
    ) -> Result<Self, usage::Capacity> {
        let lanes = lane.arena.backing.resources.lanes();
        let index = lane.index;
        let amount = amounts::Failure::new(usage);
        lanes
            .credits
            .state(index)
            .try_acquire(amount)
            .map_err(|cause| match Acquire::new(cause) {
                Acquire::Capacity(cause) => cause,
                Acquire::Backpressure(cause) => usage::Capacity::Unavailable(cause),
            })?;
        Ok(Self {
            lanes,
            index,
            amount,
        })
    }

    /// # Safety
    /// The caller consumes one outstanding reservation of this amount from this lane.
    pub(in crate::reply) unsafe fn release(
        lanes: &pool::Lanes<'_>,
        index: reply::raw::LaneIndex,
        amount: amounts::Failure,
    ) {
        unsafe { lanes.credits.refund::<_, 0, true, false>(index, amount) };
        if lanes.has_pending() {
            lanes.wake(index);
        }
    }
    pub fn usage(&self) -> usage::Usage {
        self.amount.usage()
    }
}

impl Drop for Reservation<'_, '_> {
    fn drop(&mut self) {
        // SAFETY: the private constructor admitted this unchanged amount from
        // this exact source; Reservation has no disarm or rebinding operation.
        unsafe { Self::release(self.lanes, self.index, self.amount) };
    }
}

/// The byte and protocol-value ownership transferred with one reply.
pub struct Held<'arena, 'region> {
    pub(in crate::reply::retain) bytes: Option<Bytes<'arena, 'region>>,
    pub(in crate::reply::retain) values: Option<Values<'arena, 'region>>,
}

impl<'arena, 'region> Held<'arena, 'region> {
    pub fn into_parts(
        self,
    ) -> (
        Option<Bytes<'arena, 'region>>,
        Option<Values<'arena, 'region>>,
    ) {
        (self.bytes, self.values)
    }
}
