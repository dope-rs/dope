mod flight;
pub(in crate::runtime) mod gate;
pub(in crate::runtime) mod quantum;

pub use flight::Flight;

use crate::conn::id;
use std::num::NonZero;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) struct Opening(NonZero<u32>, u32);

impl<I: Copy, const DOMAIN: u8> From<id::Handle<I, DOMAIN>> for Opening {
    fn from(handle: id::Handle<I, DOMAIN>) -> Self {
        Self(handle.position(), handle.generation())
    }
}

pub(in crate::runtime) enum Flush {
    Idle,
    More,
    Backpressure,
}
