use std::mem::size_of;

use o3::mem::{self, quota};

use crate::driver::schedule::Domain;

#[must_use = "unused scheduler budget is returned when the budget is dropped"]
#[repr(transparent)]
pub(crate) struct Budget<'turn, 'd, Lane> {
    inner: quota::Lease<'turn, Domain<'d, Lane>>,
}

pub(in crate::driver::schedule) fn share<const N: usize>(total: usize, rank: usize) -> usize {
    const { assert!(N != 0) };
    let allowed = if total < N {
        usize::from(rank < total)
    } else {
        total.div_ceil(N)
    };
    total - allowed
}

pub(in crate::driver::schedule) fn split<'turn, 'd, Lane>(
    ledger: &'turn quota::Ledger<Lane>,
    peers: usize,
    ahead: usize,
) -> mem::raw::Shared<'turn, Domain<'d>> {
    let credits = ledger.remaining();
    let allowed = if ahead == 0 {
        credits
            .saturating_sub(peers.saturating_sub(1))
            .max(credits.min(1))
    } else {
        usize::from(credits > peers.saturating_sub(ahead))
    };
    mem::raw::Shared::reserve_up(ledger, credits.saturating_sub(allowed))
}

impl<'turn, 'd, Lane> Budget<'turn, 'd, Lane> {
    pub(in crate::driver::schedule) fn lease(
        quota: &'turn mem::raw::Shared<'_, Domain<'d>>,
        limit: usize,
    ) -> Self {
        Self {
            inner: quota.lease_up_to(limit),
        }
    }

    pub(in crate::driver::schedule) fn reserve_all(ledger: &'turn quota::Ledger<Lane>) -> Self {
        Self {
            inner: quota::Lease::reserve_all(ledger),
        }
    }
}

impl<Lane> dope_sys::Budget for Budget<'_, '_, Lane> {
    fn remaining(&self) -> usize {
        self.inner.remaining()
    }

    fn take(&mut self) -> Option<quota::Take<'_>> {
        self.inner.take()
    }
}

const _: () = {
    let words = 2 * size_of::<usize>();
    assert!(size_of::<mem::raw::Shared<'static, Domain<'static>>>() == words);
    assert!(size_of::<Option<mem::raw::Shared<'static, Domain<'static>>>>() == words);
    assert!(size_of::<Budget<'static, 'static, ()>>() == words);
};
