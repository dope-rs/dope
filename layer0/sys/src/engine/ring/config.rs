use std::num;

use o3::{
    base::num::{Step, bounded},
    depot,
};

use crate::engine::ring::Context;

/// Construction inputs retain nonzero queue counts and the fixed-file ABI bound.
pub struct Build<L> {
    pub submit: num::NonZero<u32>,
    pub complete: num::NonZero<u32>,
    pub defer: bool,
    pub files: bounded::raw::U32<1, { 1 << 24 }>,
    pub receivers: u32,
    pub range: Option<bounded::raw::U32<1, { 1 << 24 }>>,
    pub receive: L,
}

/// Projects validated host settings before native construction begins.
pub trait Config<G>: Context {
    type Generation: Step;
    type Index: depot::raw::Compact;

    fn config(config: &G) -> Build<Self::Layout>;
}
