use dope_sys::table::token::{Codec, host};

pub(crate) mod poll;
pub mod raw;
pub mod token;
pub mod tuning;

type Key<T> = <<T as Codec>::Context as host::Context>::Key;
