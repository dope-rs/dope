use std::{marker, mem};

use o3::base::num::bounded;

use crate::io::reactor::complete::{self, Parts};

pub mod flags;
pub mod outcome;

use flags::Flags;
use outcome::Outcome;

type Value = bounded::raw::U32<0, { i32::MAX as u32 }>;

#[derive(Clone, Copy, Debug)]
#[repr(C, align(8))]
pub struct Cqe<T> {
    user_data: u64,
    result: i32,
    flags: u32,
    marker: marker::PhantomData<fn(T) -> T>,
}

impl<T: complete::Token> Cqe<T> {
    pub fn new(token: T, outcome: Outcome, flags: Flags) -> Self {
        Self {
            user_data: token.encode(),
            result: outcome.0,
            flags: flags.0,
            marker: marker::PhantomData,
        }
    }

    pub fn into_parts(self) -> Parts<T, Outcome, Flags> {
        Parts {
            token: T::decode(self.user_data),
            outcome: Outcome::new(self.result),
            flags: Flags::new(self.flags),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Value>() == mem::size_of::<u32>());
    assert!(mem::align_of::<Value>() == mem::align_of::<u32>());
    assert!(mem::size_of::<Parts<u64, Outcome, Flags>>() == 2 * mem::size_of::<u64>());
    assert!(mem::align_of::<Parts<u64, Outcome, Flags>>() == mem::align_of::<u64>());
    assert!(mem::size_of::<Cqe<()>>() == 16);
    assert!(mem::align_of::<Cqe<()>>() == 8);
    assert!(mem::offset_of!(Cqe<()>, user_data) == 0);
    assert!(mem::offset_of!(Cqe<()>, result) == 8);
    assert!(mem::offset_of!(Cqe<()>, flags) == 12);
};
