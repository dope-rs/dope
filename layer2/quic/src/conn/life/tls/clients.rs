use dope_tls::tls::client;
use o3::mem::{Boxed, Lease, lease};
use std::{num::NonZero, ptr};

use o3::{
    alloc,
    mem::{quota, rc},
};

use crate::{
    conn::{
        self,
        life::{initial::Client, options::Options},
    },
    errors,
    runtime::routing::Plain,
    stream,
    wire::packet::cid,
};

/// One worker's native authentication policy and session cache.
pub struct Authority {
    policy: Boxed<client::Plan, usize>,
}

impl Authority {
    pub fn try_new(target: impl Into<client::Plan>) -> Result<Self, alloc::Exhausted> {
        Ok(Self {
            policy: Boxed::try_new(target.into())?,
        })
    }

    pub fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            policy: self.policy.try_clone()?,
        })
    }

    pub(crate) fn matches(&self, other: &Self) -> bool {
        ptr::eq(self.policy.get(), other.policy.get())
    }

    pub(in crate::conn) fn target(&self) -> &client::Plan {
        self.policy.get()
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

    pub(crate) fn reserve(
        &self,
    ) -> Result<Lease<quota::Return<'_>, lease::Open>, errors::Preflight> {
        self.permits.open().ok_or(errors::Preflight::Capacity)
    }
}

impl Authority {
    pub fn connect<'d, const DOMAIN: u8, B: stream::Recv>(
        self,
        dcid: cid::Id,
        local: cid::Id,
        mut options: Options,
    ) -> Result<conn::Machine<'d, DOMAIN, B, 0>, errors::Connect> {
        Client::new(dcid, local, &mut options).try_direct::<DOMAIN, B, 0>(self, Plain, None)
    }
}
