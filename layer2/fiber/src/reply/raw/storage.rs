use crate::reply::{self, layout, order, usage::amount};
use o3::{
    alloc,
    base::cell::region,
    depot::{arena::slab, capacity},
};
use std::cell;

impl<'region, D, A: amount::Amount, const ONE: bool, const KINDS: usize>
    Storage<'region, D, A, ONE, KINDS>
{
    pub fn try_arena<E, K>(
        self,
    ) -> Result<reply::raw::Arena<'region, D, A, E, K, ONE, KINDS>, alloc::Error> {
        let Self {
            backing,
            layout,
            proof,
        } = self;
        let slots = slab::Store::try_new(capacity::Count::new(layout.entries().get()))?;
        let order = proof.bind(order::raw::Queues::try_new(layout)?);
        let lanes = layout.lane_count();
        Ok(reply::raw::Arena {
            slots,
            order,
            backing,
            lanes,
            next: cell::Cell::new(reply::raw::Retirement::Released),
        })
    }
}

pub struct Storage<'region, D, A: amount::Amount, const ONE: bool = false, const KINDS: usize = 1> {
    backing: reply::raw::Backing<'region, D, A>,
    layout: layout::Layout<ONE>,
    proof: region::Identity<'region>,
}

impl<'region, D, A: amount::Amount, const ONE: bool, const KINDS: usize>
    Storage<'region, D, A, ONE, KINDS>
{
    pub fn try_new(
        layout: layout::Layout<ONE>,
        proof: region::Identity<'region>,
    ) -> Result<Self, alloc::Error> {
        const { assert!(KINDS <= 1) };
        Ok(Self {
            backing: reply::raw::Backing::try_new(layout)?,
            layout,
            proof,
        })
    }
}
