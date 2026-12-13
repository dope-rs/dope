use dope_tls::tls::client;
use o3::{
    alloc,
    mem::{Boxed, rc},
};
use std::ptr;

use crate::{
    conn::{
        self, id,
        life::{initial::Client, options::Options, tls::Pool},
    },
    errors,
    runtime::{
        mux::auth::Owned,
        routing::{Plain, lb},
    },
    stream,
    wire::packet::cid,
};

/// One worker's native authentication policy and session cache.
pub struct Authority {
    policy: Boxed<client::Plan, usize>,
}

pub struct Routes {
    pub(crate) pool: Pool<Authority>,
    pub(crate) cipher: Option<lb::Cipher>,
}

impl Routes {
    pub fn new(pool: Pool<Authority>, cipher: Option<lb::Cipher>) -> Self {
        Self { pool, cipher }
    }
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
        ptr::eq(&*self.policy, &*other.policy)
    }

    pub(in crate::conn) fn target(&self) -> &client::Plan {
        &self.policy
    }

    pub fn connect<'d, const DOMAIN: u8, B: stream::Recv>(
        self,
        dcid: cid::Id,
        local: cid::Id,
        mut options: Options,
    ) -> Result<conn::Machine<'d, DOMAIN, B, 0>, errors::Connect> {
        Client::new(dcid, local, &mut options).try_direct::<Owned<Plain, id::Static>, DOMAIN, B, 0>(
            self,
            Plain,
            (),
            None,
        )
    }
}
