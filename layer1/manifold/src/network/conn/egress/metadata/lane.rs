use std::{cell, marker, mem::size_of};

use o3::{base::marker::ThreadBound, depot::arena::linked::fifo::ends};

use super::pool::store::index::Index;

pub(in crate) struct Lane<'d> {
    pub(in crate) links: ends::Cell<Option<Index<'d>>>,
    pub(in crate) reserve: [u32; 2],
    pub(in crate) held: cell::Cell<[u32; 2]>,
    thread: marker::PhantomData<ThreadBound>,
}

impl Lane<'_> {
    pub(in crate) fn new(reserve: [u32; 2]) -> Self {
        Self {
            links: ends::Cell::empty(),
            reserve,
            held: cell::Cell::new([0; 2]),
            thread: marker::PhantomData,
        }
    }

    pub(in crate) fn is_empty(&self) -> bool {
        self.links.is_empty()
    }
}

const _: () = assert!(size_of::<Lane<'static>>() == 6 * size_of::<u32>());
