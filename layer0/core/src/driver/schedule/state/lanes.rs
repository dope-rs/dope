use std::{marker, mem};

use o3::mem::quota;

type Invariant<'d, Lane> = marker::PhantomData<fn(&'d (), Lane) -> (&'d (), Lane)>;

pub(crate) struct Domain<'d, Lane = ()>(Invariant<'d, Lane>);

#[must_use = "unused scheduler budget is returned when the budget is dropped"]
#[repr(transparent)]
pub(crate) struct Budget<'turn, 'd, Lane> {
    inner: quota::Lease<'turn, Domain<'d, Lane>>,
}

pub(in crate::driver::schedule) fn share<'turn, 'd, const N: usize, Lane>(
    ledger: &'turn quota::Ledger<Lane>,
    rank: usize,
) -> quota::Shared<'turn, Domain<'d>> {
    const { assert!(N != 0) };
    let total = ledger.remaining();
    let allowed = if total < N {
        usize::from(rank < total)
    } else {
        total.div_ceil(N)
    };
    quota::Shared::reserve_up(ledger, total - allowed)
}

pub(in crate::driver::schedule) fn split<'turn, 'd, Lane>(
    ledger: &'turn quota::Ledger<Lane>,
    peers: usize,
    ahead: usize,
) -> quota::Shared<'turn, Domain<'d>> {
    let credits = ledger.remaining();
    let allowed = if ahead == 0 {
        credits
            .saturating_sub(peers.saturating_sub(1))
            .max(credits.min(1))
    } else {
        usize::from(credits > peers.saturating_sub(ahead))
    };
    quota::Shared::reserve_up(ledger, credits.saturating_sub(allowed))
}

impl<'turn, 'd, Lane> Budget<'turn, 'd, Lane> {
    pub(in crate::driver::schedule) fn lease(
        quota: &'turn quota::Shared<'_, Domain<'d>>,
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
    let words = 2 * mem::size_of::<usize>();
    assert!(mem::size_of::<quota::Shared<'static, Domain<'static>>>() == words);
    assert!(mem::size_of::<Option<quota::Shared<'static, Domain<'static>>>>() == words);
    assert!(mem::size_of::<Budget<'static, 'static, ()>>() == words);
};
