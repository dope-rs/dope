use o3::base::num::bounded;

/// Exact position rejected before or after the fixed-file ABI check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outside {
    Abi(bounded::raw::U32<0, { i32::MAX as u32 }>),
    Capacity {
        actual: bounded::raw::U32<0, { (1 << 24) - 1 }>,
        limit: bounded::raw::U32<0, { (1 << 24) - 1 }>,
    },
}

/// Exact accept completion evidence outside the admitted contract.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Check<P> {
    Early(P),
    Outside { probe: P, cause: Outside },
}
