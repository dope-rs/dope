use crate::network::{
    conn::egress::{self, credit},
    listener,
};
use dope_core::{driver::route::Identity, io::transfer};
use o3::{base::cell::region, depot::arena::linked::row};
use std::mem::MaybeUninit;

pub(super) enum Place<'d, ID: Identity, F, D, S> {
    Direct(D),
    Queued(F, listener::Prefix<'d, ID>, S, egress::Pending),
}

type First<'a, 'd, T, D> = row::One<
    'a,
    'd,
    T,
    MaybeUninit<()>,
    transfer::NonZero,
    <credit::Ready<'d> as credit::Access<'d>>::Book,
    D,
>;

pub(super) fn queue_prefix<'d, H, B, K: Copy, D>(
    token: &mut region::Token<region::Identity<'d>>,
    first: First<'_, 'd, row::Item<H, B, K>, D>,
    header: H,
    len: super::Positive,
) {
    first.commit(
        token,
        row::Item::header(header),
        MaybeUninit::new(()),
        transfer::NonZero::from_bound(len),
    );
}
