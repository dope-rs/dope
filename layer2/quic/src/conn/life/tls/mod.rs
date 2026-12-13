use o3::mem::{Lease, lease, quota};
use std::num::NonZero;

pub mod clients;

/// Native TLS policy with a borrowed limit on active handshakes.
pub struct Pool<A> {
    auth: A,
    permits: quota::Ledger,
}

impl<A> Pool<A> {
    pub fn new(auth: A, capacity: NonZero<usize>) -> Self {
        Self {
            auth,
            permits: quota::Ledger::new(capacity.get()),
        }
    }

    pub const fn authority(&self) -> &A {
        &self.auth
    }

    pub(crate) fn permit(&self) -> Option<Lease<quota::Return<'_>, lease::Open>> {
        self.permits.open()
    }
}
