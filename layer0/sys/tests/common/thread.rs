use std::{cell::Cell, num::NonZero};

use dope_sys::thread;

pub const STACK: NonZero<usize> = NonZero::<usize>::MIN.saturating_add(8 * 1024 * 1024 - 1);

pub struct Write<'a>(pub &'a mut u64, pub u64);

impl thread::Entry for Write<'_> {
    type Output = u64;

    fn run(self) -> u64 {
        *self.0 = self.1;
        self.1
    }
}

pub struct Owned<'a>(pub &'a mut u32);

impl thread::Entry for Owned<'_> {
    type Output = Self;

    fn run(self) -> Self {
        self
    }
}

impl Drop for Owned<'_> {
    fn drop(&mut self) {
        *self.0 += 1;
    }
}

pub struct Order<'a>(pub &'a Cell<u32>, pub u32);

impl Drop for Order<'_> {
    fn drop(&mut self) {
        self.0.set(self.0.get() * 10 + self.1);
    }
}
