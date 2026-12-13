use std::{marker, num};

use dope_sys::{io::reactor::complete, ring::cqe};

use crate::{Observed, reactor::cq::State};

pub struct Head<'a, T> {
    pub(super) state: &'a mut State,
    pub(super) ready: num::NonZero<u32>,
    pub(super) token: marker::PhantomData<fn(T) -> T>,
}

impl<'a, T> Head<'a, T> {
    pub(super) fn read(&self) -> cqe::Cqe<T> {
        let offset = (self.state.local_head & self.state.mask) as usize;
        // SAFETY: the acquired nonzero count and exclusive loan keep this CQE initialized.
        unsafe { self.state.entries.cast::<cqe::Cqe<T>>().add(offset).read() }
    }

    pub(super) fn advance(self) -> &'a State {
        self.state.local_head = self.state.local_head.wrapping_add(1);
        self.state.available = self.ready.get() - 1;
        self.state
    }

    pub fn parts(&self) -> Observed<T>
    where
        T: complete::Token,
    {
        self.read().into_parts()
    }

    pub fn commit(self) {
        self.advance().publish();
    }
}
