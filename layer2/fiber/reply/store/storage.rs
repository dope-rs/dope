use crate::reply::{self, layout, retain::Wake, usage::amount::Amount};
use o3::{
    alloc,
    base::cell::region,
    depot::queue::{links, pool::fair::credit},
};
use std::cell::Cell;

pub struct Storage<'d, D, A: Amount, E, K, const ONE: bool, const KINDS: usize> {
    backing: credit::Backing<'d, reply::Record<'d, E, K, KINDS>, Wake<'d>, reply::Items<D, A, ONE>>,
}

impl<'d, D, A: Amount, E, K, const ONE: bool, const KINDS: usize>
    Storage<'d, D, A, E, K, ONE, KINDS>
{
    pub fn try_new(layout: layout::Layout<ONE>) -> Result<Self, alloc::Error> {
        const { assert!(KINDS <= 1) };
        let (plan, payloads) = layout.into_parts();
        Ok(Self {
            backing: credit::Backing::try_items(plan, payloads)?,
        })
    }

    pub fn bind<P>(
        self,
        issue: &region::Token<region::Identity<'d, 1>>,
        scope: links::raw::Scope<'d, P>,
    ) -> Result<super::Arena<'d, D, A, E, K, ONE, KINDS, P>, alloc::Error> {
        Ok(super::Arena {
            installed: self.backing.bind(issue, scope)?,
            next: Cell::new(super::Retirement::Released),
        })
    }
}
