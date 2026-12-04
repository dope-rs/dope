use std::mem::size_of;

use o3::mem::{self, quota};

use crate::driver::schedule::Domain;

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

const _: () = {
    let words = 2 * size_of::<usize>();
    assert!(size_of::<mem::raw::Shared<'static, Domain<'static>>>() == words);
    assert!(size_of::<Option<mem::raw::Shared<'static, Domain<'static>>>>() == words);
};
