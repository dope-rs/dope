use crate::{
    conn::{self, seat::sealed},
    worker,
};
use dope::queue;
use o3::proof;
use std::mem;

type Beds<'d, K, N> =
    <<K as conn::Kind<'d>>::Intake as sealed::Sealed>::Bed<'d, <K as conn::Kind<'d>>::Protocol, N>;

/// storage of a kind for the life of its ring
pub struct Bed<'d, K: conn::Kind<'d>, N: worker::Nat + 'd> {
    pub(super) seats: mem::MaybeUninit<Beds<'d, K, N>>,
    pub(super) peers: mem::MaybeUninit<Box<[mem::MaybeUninit<queue::Peer>]>>,
}

impl<'d, K: conn::Kind<'d>, N: worker::Nat> proof::Primal for Bed<'d, K, N> {
    const BLANK: Self = Self {
        seats: mem::MaybeUninit::uninit(),
        peers: mem::MaybeUninit::uninit(),
    };
}
