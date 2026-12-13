use std::mem::size_of;

use o3::mem::{
    Lease,
    quota::{Ledger, Return},
};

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
    ledger: &'turn Ledger<Lane>,
    peers: usize,
    ahead: usize,
) -> Lease<Return<'turn, Domain<'d>, Ledger<Domain<'d>>>> {
    let credits = ledger.remaining();
    let allowed = if ahead == 0 {
        credits
            .saturating_sub(peers.saturating_sub(1))
            .max(credits.min(1))
    } else {
        usize::from(credits > peers.saturating_sub(ahead))
    };
    ledger.share_up(credits.saturating_sub(allowed))
}

const _: () = {
    let words = 2 * size_of::<usize>();
    assert!(size_of::<Lease<Return<'static, Domain<'static>, Ledger<Domain<'static>>>>>() == words);
    assert!(
        size_of::<Option<Lease<Return<'static, Domain<'static>, Ledger<Domain<'static>>>>>>()
            == words
    );
};
