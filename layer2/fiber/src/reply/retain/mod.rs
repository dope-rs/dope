//! Retained reply accounting and ownership.

use crate::reply::Item;
use crate::reply::usage::amount;
use o3::depot::arena::linked;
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

pub trait Output<'out, 'arena, D, A: amount::Amount, const ONE: bool> {
    type Place;
    type Value;

    fn store(
        self,
        place: Self::Place,
        item: linked::raw::Live<Item<D, A>, linked::raw::Borrow<'arena, Item<D, A>, false>>,
    ) -> Self::Value;
}
