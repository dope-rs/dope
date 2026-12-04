//! Retained reply accounting and ownership.

use crate::reply;
use crate::reply::Item;
use crate::reply::retain::grant::payload;
use crate::reply::usage;
use crate::reply::usage::Acquire;
use crate::reply::usage::amount;
use o3::depot::arena::linked;
mod bytes;
pub(in crate::reply) mod grant;
pub mod pool;
pub mod raw;
mod values;

pub use bytes::Bytes;
pub use values::Values;

/// Payload credits held separately from arriving rows until the owner is dropped.
/// The caller owns the matching byte storage and protocol-value records.
#[must_use = "dropping the reservation returns its payload credits"]
pub struct Reservation<'arena, 'region> {
    lane: pool::Lane<'arena, 'region>,
    amount: payload::Failure,
}

impl<'arena, 'region> Reservation<'arena, 'region> {
    pub fn try_new<D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize>(
        lane: reply::raw::Lane<'arena, 'region, D, A, E, K, ONE, KINDS>,
        usage: usage::Usage,
    ) -> Result<Self, usage::Capacity> {
        let source = lane
            .arena
            .backing
            .resources
            .lanes()
            .credits
            .state(lane.index);
        let amount = payload::Failure::new(usage);
        source
            .try_acquire(amount)
            .map_err(|cause| match Acquire::new(cause) {
                Acquire::Capacity(cause) => cause,
                Acquire::Backpressure(cause) => usage::Capacity::Unavailable(cause),
            })?;
        Ok(Self {
            lane: pool::Lane::new(lane),
            amount,
        })
    }

    pub fn usage(&self) -> usage::Usage {
        self.amount.usage()
    }
}

impl Drop for Reservation<'_, '_> {
    fn drop(&mut self) {
        // SAFETY: the private constructor admitted this unchanged amount from
        // this exact source; Reservation has no disarm or rebinding operation.
        unsafe { self.lane.release(self.amount) };
    }
}

/// The byte and protocol-value ownership transferred with one reply.
pub struct Held<'arena, 'region> {
    pub(in crate::reply::retain) bytes: Option<Bytes<'arena, 'region>>,
    pub(in crate::reply::retain) values: Option<Values<'arena, 'region>>,
}

impl<'arena, 'region> Held<'arena, 'region> {
    const fn empty() -> Self {
        Self {
            bytes: None,
            values: None,
        }
    }

    pub fn into_parts(
        self,
    ) -> (
        Option<Bytes<'arena, 'region>>,
        Option<Values<'arena, 'region>>,
    ) {
        (self.bytes, self.values)
    }
}

/// A value detached from its reply slot without releasing its resources.
pub struct Retained<'arena, 'region, T> {
    pub(super) value: T,
    pub(super) held: Held<'arena, 'region>,
}

impl<'arena, 'region, T> Retained<'arena, 'region, T> {
    pub const fn new(value: T, held: Held<'arena, 'region>) -> Self {
        Self { value, held }
    }

    pub fn value(&self) -> &T {
        &self.value
    }

    pub fn into_parts(self) -> (T, Held<'arena, 'region>) {
        (self.value, self.held)
    }
}

pub trait Output<'out, 'arena, 'region, D, A: amount::Amount> {
    type Place;
    type Value;

    fn store(
        place: Self::Place,
        item: linked::raw::Live<Item<D, A>, linked::raw::Borrow<'arena, Item<D, A>, false>>,
        held: Held<'arena, 'region>,
    ) -> Self::Value;
}
