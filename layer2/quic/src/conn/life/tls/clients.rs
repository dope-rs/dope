use dope_tls::tls::client;
use o3::mem::{Boxed, Lease, lease};
use std::{num::NonZero, ptr};

use o3::{
    alloc,
    mem::{quota, rc},
};

use crate::{
    conn::{
        self, id,
        life::{initial::Client, options::Options},
    },
    errors,
    runtime::{
        mux::auth::{Boundary, Owned},
        routing::{Plain, Shard, lb},
    },
    stream,
    wire::packet::cid,
};

/// One worker's native authentication policy and session cache.
pub struct Authority {
    policy: Boxed<Policy, usize>,
}

struct Policy {
    target: client::Plan,
    cipher: Option<lb::Cipher>,
}

impl Authority {
    pub fn try_new(target: impl Into<client::Plan>) -> Result<Self, alloc::Exhausted> {
        Self::try_policy(target.into(), None)
    }

    pub fn try_routed(target: impl Into<client::Plan>, key: &lb::Key) -> Result<Self, lb::Error> {
        Ok(Self::try_policy(
            target.into(),
            Some(lb::Cipher::try_new(key)?),
        )?)
    }

    fn try_policy(
        target: client::Plan,
        cipher: Option<lb::Cipher>,
    ) -> Result<Self, alloc::Exhausted> {
        Ok(Self {
            policy: Boxed::try_new(Policy { target, cipher })?,
        })
    }

    pub(crate) fn cipher(&self) -> Option<&lb::Cipher> {
        self.policy.cipher.as_ref()
    }

    pub(in crate::conn) fn matches_peer<A: Boundary, const RETRY: bool>(
        &self,
        shard: Option<Shard>,
        id: &cid::Id,
    ) -> bool {
        let Some(shard) = shard else {
            return true;
        };
        let actual = match self.cipher() {
            Some(cipher) if A::PEER_LB => cipher.shard(id.as_slice()),
            Some(_) => None,
            None => Shard::from_bytes::<RETRY>(id.as_slice()),
        };
        actual == Some(shard)
    }

    pub fn try_clone(&self) -> Result<Self, rc::Error> {
        Ok(Self {
            policy: self.policy.try_clone()?,
        })
    }

    pub(crate) fn matches(&self, other: &Self) -> bool {
        ptr::eq(&*self.policy, &*other.policy)
    }

    pub(in crate::conn) fn target(&self) -> &client::Plan {
        &self.policy.target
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
        Client::new(dcid, local, &mut options)
            .try_direct::<Owned<Plain, id::Static>, DOMAIN, B, 0>(self, Plain, None)
    }
}
