//! Linear reply value leases.

use o3::{depot::arena::linked::slots, mem};

use crate::reply::{
    Item,
    retain::{grant::payload, pool::LeaseEdge},
    usage,
};

/// A scalar reply retained in its original pool slot.
pub struct Node<'arena, 'region, D: usage::Footprint<Amount: usage::ValueAmount>> {
    pub(in crate::reply) value: slots::Live<Item<D>, slots::Borrow<'arena, Item<D>, false>>,
    pub(in crate::reply) _claim:
        mem::Lease<LeaseEdge<'arena, 'region, payload::Failure<D::Amount>>>,
}

impl<D: usage::Footprint<Amount: usage::ValueAmount>> Node<'_, '_, D> {
    pub fn get(&self) -> &D {
        &self.value.get().value
    }
}
