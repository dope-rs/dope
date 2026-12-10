mod cause;
mod error;
mod failure;
mod primary;
pub use cause::Cause;
pub use error::Error;
pub use failure::Failure;
use o3::base::num::bounded;
pub use primary::Primary;

use crate::{io::Close, memory, ring::map};

type Creation<S> = Error<<S as Create>::Setup, <S as Create>::Map, <S as Create>::Cleanup>;

/// Creates a single-issuer ring with the requested queue capacities.
pub trait Create: Close + Sized {
    type Setup: Copy;
    type Map: Copy;
    type Unmap;
    type Cleanup: memory::Cleanup<Cause<Self::Setup, Self::Map>, Error = map::Failure<Self::Unmap>>;

    fn new<const MIN: u32, const MAX: u32, const CQ: u32>(
        submit: bounded::raw::U32<MIN, MAX>,
        complete: bounded::raw::U32<1, CQ>,
        defer: bool,
    ) -> Result<Self, Creation<Self>>;
}
