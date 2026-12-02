//! Stable storage shared by reply slot views.

use o3::{alloc, alloc::tail, depot};

use crate::reply::{self, layout, retain::pool, usage};

pub(in crate::reply) struct Backing<'region, D, A: usage::amount::Amount> {
    pub(in crate::reply) items: depot::raw::Arena<reply::Item<D, A>, (), false>,
    pub(in crate::reply) resources: pool::Pool<'region>,
}

impl<'region, D, A: usage::amount::Amount> Backing<'region, D, A> {
    pub(in crate::reply) fn try_new<const ONE: bool>(
        layout: layout::Layout<ONE>,
    ) -> Result<Self, alloc::Error> {
        let slots = pool::Slots::try_new(layout)?;
        let items = depot::raw::Arena::try_new(layout.data_capacity::<A>())?;
        let memory = tail::Plan::try_new(layout.entries())?.try_allocate()?;
        let resources = pool::Pool::new(layout, slots, memory);
        Ok(Self { items, resources })
    }
}
