pub mod key;
mod prefix;
pub mod seccomp;
pub use prefix::Prefix;

use dope_sys::{
    io::reactor::complete,
    ring::{
        Source,
        create::{self, Create},
    },
};
use dope_uring::Backend;
use o3::base::num::bounded;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Token(pub u64);

type Owner = <Backend as Source>::Ring<Token>;
type Setup =
    create::Error<<Owner as Create>::Setup, <Owner as Create>::Map, <Owner as Create>::Cleanup>;
pub trait Ring {
    fn try_ring<const SQ: u32, const CQ: u32>(defer: bool) -> Result<Owner, Setup>;
}

impl Ring for Backend {
    fn try_ring<const SQ: u32, const CQ: u32>(defer: bool) -> Result<Owner, Setup> {
        try_create::<Token, SQ, CQ>(defer)
    }
}

pub(crate) fn try_create<T: complete::raw::Token, const SQ: u32, const CQ: u32>(
    defer: bool,
) -> Result<<Backend as Source>::Ring<T>, Setup> {
    <<Backend as Source>::Ring<T> as Create>::new(
        bounded::raw::U32::<1, { u32::MAX }>::exact::<SQ>(),
        bounded::raw::U32::<1, { u32::MAX }>::exact::<CQ>(),
        defer,
    )
}

// SAFETY: Token is a transparent u64 admitting every kernel-returned bit pattern.
unsafe impl complete::raw::Token for Token {}

pub const CAPACITY: u32 = 8;
pub const BATCH_WIDTH: u32 = 5;
pub const BATCHES: u64 = 3;
