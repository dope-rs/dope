use crate::post;
use dope::queue;
use o3::proof;
use std::mem;

type Rows<T> = mem::MaybeUninit<Box<[mem::MaybeUninit<T>]>>;

pub struct Bed<'d, N> {
    pub(super) pages: Rows<queue::Page<'d>>,
    pub(super) sends: Rows<post::Group<'d, N>>,
}

impl<N> proof::Primal for Bed<'_, N> {
    const BLANK: Self = Self {
        pages: mem::MaybeUninit::uninit(),
        sends: mem::MaybeUninit::uninit(),
    };
}
