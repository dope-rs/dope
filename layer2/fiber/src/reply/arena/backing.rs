//! Stable storage shared by reply slot views.

use o3::{alloc, alloc::tail, depot};

use crate::reply::{self, layout, retain::pool, usage::Footprint};

pub(in crate::reply) struct Backing<'region, D: Footprint> {
    pub(in crate::reply) items: depot::raw::Arena<reply::Item<D>, (), false>,
    pub(in crate::reply) resources: pool::Pool<'region>,
}

impl<'region, D: Footprint> Backing<'region, D> {
    pub(in crate::reply) fn try_new(layout: layout::Layout) -> Result<Self, alloc::Error> {
        let slots = pool::Slots::try_new(layout)?;
        let items = depot::raw::Arena::try_new(layout.data_capacity::<D>())?;
        let memory = tail::Plan::try_new(layout.entries())?.try_allocate()?;
        let resources = pool::Pool::new(layout, slots, memory);
        Ok(Self { items, resources })
    }
}