use std::marker;

use dope_sys::ring::cqe;
use o3::base::num::bounded;

use crate::reactor::cq;

pub struct Queue<'a, T>(&'a mut cq::raw::State, marker::PhantomData<fn(T) -> T>);

impl<'a, T> Queue<'a, T> {
    pub(crate) const fn new(state: &'a mut cq::raw::State) -> Self {
        Self(state, marker::PhantomData)
    }

    /// Acquires CQEs published by the kernel without touching the local head.
    pub fn acquire(&mut self) {
        self.0.acquire();
    }

    /// Publishes every CQE consumed through this queue.
    pub fn publish(&mut self) {
        self.0.publish();
    }

    /// Publishes consumed CQEs and then acquires completions produced since the
    /// preceding acquisition.
    pub fn refresh(&mut self) {
        self.0.publish();
        self.0.acquire();
    }

    pub fn len(&self) -> bounded::raw::U32<0, { u32::MAX }> {
        bounded::raw::U32::clamp(self.0.available as usize)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn pop(&mut self) -> Option<cqe::Cqe<T>> {
        self.0.pop()
    }

    pub fn front(&mut self) -> Option<cq::raw::Head<'_, T>> {
        self.0.front()
    }

    pub fn available(&self) -> bounded::raw::U32<0, { u32::MAX }> {
        bounded::raw::U32::clamp(self.0.observed() as usize)
    }
}
