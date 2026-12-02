//! Linear reply value leases.

use std::marker::PhantomData;

use o3::{depot::arena::linked, mem};

use crate::reply::{
    Item,
    retain::{Held, grant::payload, pool::LeaseEdge},
    usage,
};

/// A scalar reply retained in its original pool slot.
pub struct Node<
    'arena,
    'region,
    D,
    A: usage::amount::Amount,
    G = mem::Lease<LeaseEdge<'arena, 'region, payload::Failure<A>>>,
> {
    pub(in crate::reply) value:
        linked::raw::Live<Item<D, A>, linked::raw::Borrow<'arena, Item<D, A>, false>>,
    pub(in crate::reply) _claim: G,
    pub(in crate::reply) _region: PhantomData<&'region ()>,
}

impl<D, A: usage::amount::Amount, G> Node<'_, '_, D, A, G> {
    pub fn get(&self) -> &D {
        &self.value.get().0
    }
}

impl<'arena, 'region, D, A: usage::amount::Amount>
    Node<'arena, 'region, D, A, Held<'arena, 'region>>
{
    pub fn into_parts(self) -> (D, Held<'arena, 'region>) {
        let Self { value, _claim, .. } = self;
        (value.into_inner().0, _claim)
    }
}
