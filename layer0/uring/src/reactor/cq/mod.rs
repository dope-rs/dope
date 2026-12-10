use std::mem;

mod entry;
pub mod flags;
pub mod message;
pub(crate) use message::Output;
pub(crate) use message::{Capacity, Length};
pub mod outcome;
mod queue;
pub mod raw;

pub use entry::Entry;
use o3::base::num::bounded;
pub(crate) use queue::Queue;

type Value = bounded::raw::U32<0, { i32::MAX as u32 }>;

const _: () = {
    assert!(mem::size_of::<bounded::raw::U32<0, { i32::MAX as u32 }>>() == mem::size_of::<u32>());
    assert!(mem::align_of::<bounded::raw::U32<0, { i32::MAX as u32 }>>() == mem::align_of::<u32>());
};
