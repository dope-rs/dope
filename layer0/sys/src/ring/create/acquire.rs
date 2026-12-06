use std::num;

use o3::base::num::bounded;

use crate::{memory, ring::create::Create};

type Acquired<S, L, P> =
    Result<(S, Option<<S as Acquire<L, P>>::Range>), Result<P, <S as Acquire<L, P>>::Resources>>;

/// Acquires the ring and retains every partially admitted native resource.
pub trait Acquire<L, P: Copy>: Create {
    type Range;
    type Resources: memory::Cleanup<P>;

    fn acquire<const FILES: u32>(
        submit: num::NonZero<u32>,
        complete: num::NonZero<u32>,
        defer: bool,
        files: bounded::raw::U32<1, FILES>,
        range: Option<bounded::raw::U32<1, { 1 << 24 }>>,
    ) -> Acquired<Self, L, P>;
}
