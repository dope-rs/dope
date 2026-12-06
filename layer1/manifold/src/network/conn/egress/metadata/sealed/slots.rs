use dope_core::driver::route::Identity;
use dope_net::link::egress::lane::{Capacity, Lane};
use o3::alloc;
use std::marker::PhantomData;

use crate::network::conn::pool::Key;

pub(in crate::network::conn::egress::metadata) struct Slots<'d, S, O> {
    entries: Box<[S]>,
    owner: PhantomData<(&'d (), O)>,
}

impl<S, O> Slots<'_, S, O> {
    pub(in crate::network::conn::egress::metadata) fn try_new(
        count: Capacity,
    ) -> Result<Self, alloc::Error>
    where
        S: Default,
    {
        Ok(Self {
            entries: alloc::BoxSliceExt::try_default(count.count().get())?,
            owner: PhantomData,
        })
    }

    pub(in crate::network::conn::egress::metadata) fn get(&self, lane: Lane) -> Option<&S> {
        self.entries.get(lane.index().into_usize())
    }
}

impl<'d, S, ID: Identity> Slots<'d, S, ID> {
    pub(in crate::network::conn::egress::metadata) fn bind(&mut self, key: Key<'d, ID>) -> &mut S {
        // SAFETY: the connection pool and its egress lanes share the installed route capacity.
        // This driver-bound key identifies a slot admitted by that pool.
        unsafe { self.entries.get_unchecked_mut(key.index().into_usize()) }
    }
}
