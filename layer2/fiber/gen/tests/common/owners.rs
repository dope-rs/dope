use std::cell::Cell;

use crate::common::poll::Yield;
use fibers::fiber_fn;

pub struct Guard<'a>(pub &'a Cell<usize>);

impl Drop for Guard<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() + 1);
    }
}

#[fiber_fn('d, fibers)]
impl Guard<'_> {
    pub async fn receiver<'d>(self) {}

    pub async fn named<'a, 'd>(_guard: Guard<'a>) {}

    pub async fn destructured<'a, 'd>(_guards @ (_, _): (Guard<'a>, Guard<'a>)) {}
}

pub struct Order<'a>(pub &'a Cell<usize>, pub usize);

impl Drop for Order<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() * 10 + self.1);
    }
}

#[fiber_fn('d, fibers)]
impl Order<'_> {
    pub async fn patterns<'a, 'd>(
        ref mut value: usize,
        (ref mut first, _): (Order<'a>, Order<'a>),
        _last: Order<'a>,
    ) -> (usize, usize) {
        *value += 1;
        Yield::new().await;
        first.1 += 3;
        (*value, first.0.get())
    }
}
