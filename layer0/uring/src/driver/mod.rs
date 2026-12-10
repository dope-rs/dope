use dope_sys::{
    engine::ring,
    table::token::{Codec, Context, host},
};

pub(crate) mod engine;
pub(crate) mod poll;
pub mod raw;
pub mod token;
pub mod tuning;

type Key<T> = <<T as Codec>::Context as host::Context>::Key;
type Identity<C> = <<C as ring::Context>::Token as Codec>::Context;
type NativeSlot<C> = <Identity<C> as Context>::Slot;
