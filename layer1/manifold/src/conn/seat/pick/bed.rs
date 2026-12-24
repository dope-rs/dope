use crate::conn::seat::pick;
use dope::queue;
use std::mem;

pub struct Bed<'d, L> {
    pub(crate) slow: Box<[mem::MaybeUninit<pick::Cargo<'d, L>>]>,
    pub(crate) loads: Box<[mem::MaybeUninit<queue::Load<L>>]>,
}
