use crate::reply::usage;
use crate::reply::usage::amount::Amount;
use o3::mem;
use std::mem::size_of;
use std::{num, ops};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::reply::retain) struct Units<const BYTES: bool>(
    pub(in crate::reply::retain) num::NonZero<usize>,
);

// SAFETY: the positive amount belongs only to the statically selected dimension.
unsafe impl<const BYTES: bool> mem::raw::Amount<3, usize> for Units<BYTES> {
    const AXES: ops::Range<usize> = if BYTES { 2..3 } else { 1..2 };

    fn get(self) -> [usize; 3] {
        let count = self.0.get();
        if BYTES { [0, 0, count] } else { [0, count, 0] }
    }
}

/// One payload data unit, with no value or byte component.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::reply) struct Data;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::reply) struct Value<A = usage::Usage>(A);

#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Failure<A = usage::Usage>(A);

// SAFETY: `Data` represents exactly one payload data unit.
unsafe impl mem::raw::Amount<3, usize> for Data {
    const AXES: ops::Range<usize> = 0..1;

    fn get(self) -> [usize; 3] {
        [1, 0, 0]
    }
}

// SAFETY: `Value` fixes data at one and stores its exact usage components.
unsafe impl<A: Amount> mem::raw::Amount<3, usize> for Value<A> {
    fn get(self) -> [usize; 3] {
        let usage = self.0.usage();
        [1, usage.values(), usage.bytes().get()]
    }
}

// SAFETY: `Failure` fixes data at zero and stores its exact usage components.
unsafe impl<A: Amount> mem::raw::Amount<3, usize> for Failure<A> {
    const AXES: ops::Range<usize> = 1..3;

    fn get(self) -> [usize; 3] {
        let usage = self.0.usage();
        [0, usage.values(), usage.bytes().get()]
    }
}

impl<A: Amount> Value<A> {
    pub(in crate::reply) const fn new(amount: A) -> Self {
        Self(amount)
    }

    pub(in crate::reply) fn retained(self) -> Failure<A> {
        Failure(self.0)
    }
}

impl Failure {
    pub(in crate::reply) const fn new(usage: usage::Usage) -> Self {
        Self(usage)
    }

    pub(in crate::reply) const fn empty() -> Self {
        Self(usage::Usage::ZERO)
    }
}

impl<A: Amount> Failure<A> {
    pub(in crate::reply) fn usage(self) -> usage::Usage {
        self.0.usage()
    }
}

const _: [(); size_of::<Data>()] = [(); 0];
const _: [(); size_of::<Value>()] = [(); 2 * size_of::<usize>()];
const _: [(); size_of::<Failure>()] = [(); 2 * size_of::<usize>()];
const _: [(); size_of::<Option<Units<false>>>()] = [(); size_of::<usize>()];
const _: [(); size_of::<Option<Units<true>>>()] = [(); size_of::<usize>()];
