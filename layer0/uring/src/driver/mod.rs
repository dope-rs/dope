use crate::reactor::{Held, ring::Ready};
use dope_sys::{
    engine::ring::Context,
    io::{Close, socket::option},
    table::token::{Codec, host},
};

pub(crate) mod engine;
pub(crate) mod poll;
pub(crate) mod raw;
pub(crate) mod token;
pub(crate) mod tuning;

type Key<T> = <<T as Codec>::Context as host::Context>::Key;
type Closing<C> = Held<
    <Ready<<C as Context>::Token, <C as Context>::Layout> as Close>::State,
    <<C as Context>::Tuning as option::tuning::raw::Quiesce>::Storage,
>;
