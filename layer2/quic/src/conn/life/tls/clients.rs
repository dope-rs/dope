use std::{num::NonZero, ptr, sync::Arc};

use o3::{
    alloc,
    mem::{self, quota, rc},
};
use rustls::{ClientConfig, pki_types::ServerName};

use crate::errors;

/// One worker's native authentication policy and session cache.
pub struct Authority {
    policy: mem::raw::Owner<Policy, usize>,
}

struct Policy {
    count: mem::raw::Count<usize>,
    config: Arc<ClientConfig>,
    name: ServerName<'static>,
}

impl Policy {
    fn try_new(value: Self) -> Result<mem::raw::Owner<Self, usize>, alloc::Exhausted> {
        let owner: Box<Self> = alloc::BoxExt::try_new(value)?;
        // SAFETY: the allocation transfers its one initialized counted edge.
        Ok(unsafe { mem::raw::Owner::from_raw(ptr::NonNull::from(Box::leak(owner))) })
    }
}

// SAFETY: every owning edge uses this policy's stable, private count.
unsafe impl mem::raw::Edge<usize> for Policy {
    fn count(&self) -> &mem::raw::Count<usize> {
        &self.count
    }
}

// SAFETY: the last edge transfers the original allocation and both native owners.
unsafe impl mem::raw::Target<usize> for Policy {
    unsafe fn destroy(pointer: ptr::NonNull<Self>) {
        // SAFETY: this is the unique original Box after its final edge ended.
        unsafe { drop(Box::from_raw(pointer.as_ptr())) };
    }
}

impl Authority {
    pub fn try_new(
        config: ClientConfig,
        name: ServerName<'static>,
    ) -> Result<Self, alloc::Exhausted> {
        let config = Arc::new(config);
        let policy = Policy {
            count: mem::raw::Count::one(),
            config,
            name,
        };
        Ok(Self {
            policy: Policy::try_new(policy)?,
        })
    }

    pub fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            policy: self.policy.try_clone()?,
        })
    }

    pub(crate) fn matches(&self, other: &Self) -> bool {
        self.policy.as_ptr() == other.policy.as_ptr()
    }

    pub(in crate::conn) fn config(&self) -> &Arc<ClientConfig> {
        &self.policy.get().config
    }

    pub(in crate::conn) fn name(&self) -> ServerName<'static> {
        self.policy.get().name.clone()
    }
}

/// Native TLS policy with a borrowed limit on active handshakes.
pub struct Pool {
    auth: Authority,
    permits: quota::Ledger,
}

impl Pool {
    pub fn new(auth: Authority, capacity: NonZero<usize>) -> Self {
        Self {
            auth,
            permits: quota::Ledger::new(capacity.get()),
        }
    }

    pub const fn authority(&self) -> &Authority {
        &self.auth
    }

    pub(crate) fn reserve(&self) -> Result<super::Permit<'_>, errors::Preflight> {
        self.permits.open().ok_or(errors::Preflight::Capacity)
    }
}

impl Authority {
    pub fn connect<'d, const DOMAIN: u8, B: crate::stream::Recv>(
        self,
        dcid: crate::wire::packet::cid::Id,
        local: crate::wire::packet::cid::Id,
        options: crate::conn::life::options::Options,
    ) -> Result<crate::conn::Machine<'d, DOMAIN, B, 0>, crate::errors::Connect> {
        crate::conn::life::initial::Client::new(dcid, local, options).try_direct::<DOMAIN, B, 0>(
            self,
            crate::runtime::routing::Plain,
            None,
        )
    }
}
