use crate::conn::seat::own;
use dope::queue;
use std::mem;

pub struct Bed<'d, N, L> {
    pub(crate) pages: Box<[mem::MaybeUninit<queue::Page<'d>>]>,
    pub(crate) loads: Box<[mem::MaybeUninit<own::Cargo<'d, N, L>>]>,
}
