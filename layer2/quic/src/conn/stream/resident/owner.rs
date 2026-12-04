use o3::base::cell::region;

use std::mem;

use crate::conn::{
    scope::Access,
    stream::resident::{Foreign, Handle, Local, Origin, Stale},
};
use crate::stream::Recv;

/// Zero-size resident auth for one lexical connection access.
#[derive(Clone, Copy)]
pub struct Owner<'conn> {
    _brand: region::Identity<'conn>,
}

impl<'conn> Owner<'conn> {
    pub fn try_new<'d, const DOMAIN: u8, B: Recv, const TRACKED: usize>(
        access: &Access<'conn, 'd, DOMAIN, B, TRACKED>,
        origin: Origin,
    ) -> Result<Self, Foreign> {
        let current = access.registry().origin();
        if origin != current {
            return Err(Foreign::new(current, origin));
        }
        Ok(Self {
            _brand: access.brand(),
        })
    }

    pub fn bind<'d, const DOMAIN: u8, B: Recv, const TRACKED: usize>(
        self,
        access: &Access<'conn, 'd, DOMAIN, B, TRACKED>,
        local: Local,
    ) -> Result<Handle<'conn>, Stale> {
        access.machine.streams.state.resident.try_id(local)?;
        Ok(Handle::new(local))
    }
}

const _: () = {
    assert!(mem::size_of::<Owner<'static>>() == 0);
    assert!(mem::align_of::<Owner<'static>>() == 1);
    assert!(!mem::needs_drop::<Owner<'static>>());
};
