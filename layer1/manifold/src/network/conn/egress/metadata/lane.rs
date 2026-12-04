use std::{cell, marker, mem::size_of};

use o3::{base::marker::ThreadBound, depot::arena::linked::fifo::ends};

use crate::network::conn::egress::metadata::pool::store::index::Index;

pub(crate) struct Lane<'d> {
    pub(crate) links: ends::Cell<Option<Index<'d>>>,
    pub(crate) reserve: [u32; 2],
    pub(crate) held: cell::Cell<[u32; 2]>,
    thread: marker::PhantomData<ThreadBound>,
}

impl Lane<'_> {
    pub(crate) fn new(reserve: [u32; 2]) -> Self {
        Self {
            links: ends::Cell::empty(),
            reserve,
            held: cell::Cell::new([0; 2]),
            thread: marker::PhantomData,
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.links.is_empty()
    }
}

const _: () = assert!(size_of::<Lane<'static>>() == 6 * size_of::<u32>());
