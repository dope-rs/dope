use o3::mem::{Lease, lease};
use std::num::NonZero;

use o3::mem::quota;

use crate::{conn::life::accept, errors};

/// Native server policy with an exact borrowed active-handshake limit.
pub struct Pool<const DOMAIN: u8 = 0> {
    auth: accept::Authority<DOMAIN>,
    permits: quota::Ledger,
}

impl<const DOMAIN: u8> Pool<DOMAIN> {
    pub fn new(auth: accept::Authority<DOMAIN>, capacity: NonZero<usize>) -> Self {
        Self {
            auth,
            permits: quota::Ledger::new(capacity.get()),
        }
    }

    pub const fn authority(&self) -> &accept::Authority<DOMAIN> {
        &self.auth
    }

    pub(crate) fn reserve(&self) -> Result<Lease<quota::Return<'_>, lease::Open>, errors::Connect> {
        self.permits.open().ok_or(errors::Connect::Capacity)
    }
}
