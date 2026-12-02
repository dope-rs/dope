//! Retained reply accounting and ownership.

use crate::reply::{retain::grant::payload, usage};

mod bytes;
pub(in crate::reply) mod grant;
mod lease;
pub(in crate::reply) mod pool;
pub(in crate::reply) mod raw;
mod retained;
mod values;

pub use bytes::Bytes;
pub use lease::Node;
pub(in crate::reply) use retained::Output;
pub use retained::Retained;
pub use values::Values;

/// Payload credits held separately from arriving rows until the owner is dropped.
/// The caller owns the matching byte storage and protocol-value records.
#[must_use = "dropping the reservation returns its payload credits"]
pub struct Reservation<'arena, 'region> {
    lane: pool::Lane<'arena, 'region>,
    amount: payload::Failure,
}

impl Reservation<'_, '_> {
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
