use o3::base::cell::region;

use std::mem;

use crate::conn::{
    scope::Access,
    stream::resident::{Foreign, Handle, Local, Origin, Stale},
};
use crate::stream::Recv;

/// Zero-size resident auth for one lexical connection access.
pub struct Owner<'conn, Z = ()> {
    brand: region::Identity<'conn, 0, Z>,
}

impl<Z> Clone for Owner<'_, Z> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<Z> Copy for Owner<'_, Z> {}

impl<'conn, Z> Owner<'conn, Z> {
    pub fn try_new<'d, const DOMAIN: u8, B: Recv, const TRACKED: usize>(
        access: &Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
        origin: Origin,
    ) -> Result<Self, Foreign> {
        let current = access.registry().origin();
        if origin != current {
            return Err(Foreign::new(current, origin));
        }
        Ok(Self {
            brand: access.brand(),
        })
    }

    pub fn bind<'d, const DOMAIN: u8, B: Recv, const TRACKED: usize>(
        self,
        access: &Access<'conn, 'd, DOMAIN, B, TRACKED, Z>,
        local: Local,
    ) -> Result<Handle<'conn, Z>, Stale> {
        access.machine.streams.state.resident.try_id(local)?;
        Ok(Handle::new(local, self.brand))
    }
}

const _: () = {
    assert!(mem::size_of::<Owner<'static>>() == 0);
    assert!(mem::align_of::<Owner<'static>>() == 1);
    assert!(!mem::needs_drop::<Owner<'static>>());
};
