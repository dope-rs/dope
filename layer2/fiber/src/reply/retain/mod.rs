//! Retained reply accounting and ownership.

use o3::mem::{self, lease::Open};
mod bytes;
pub(in crate::reply) mod grant;
pub mod pool;
pub mod raw;
mod sealed;
mod values;

pub use bytes::Bytes;
pub use sealed::{
    credits::{Held, Reservation},
    retained::Retained,
};
pub use values::Values;

type Claim<'a, 'd, A> = mem::Lease<pool::LeaseEdge<'a, 'd, A>, Open>;
