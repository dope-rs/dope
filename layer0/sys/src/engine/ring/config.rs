use std::num;

use o3::base::num::bounded;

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
