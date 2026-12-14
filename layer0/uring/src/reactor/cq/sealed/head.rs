use dope_sys::{io::reactor::complete, ring::cqe};

use o3::depot::queue::ring;

use crate::{Observed, reactor::cq::sealed::Cursor};

pub struct Head<'a, T> {
    pub(super) slot: ring::raw::Peek<'a, Cursor, cqe::Cqe<T>>,
    pub(super) tail: u32,
}

impl<T> Head<'_, T> {
    pub fn parts(&self) -> Observed<T>
    where
        T: complete::Token,
    {
        self.slot.read().into_parts()
    }

    pub fn commit(self) {
        let plane = self.slot.advance();
        plane.state.snapshot = self.tail;
        Cursor::publish(plane);
    }
}
