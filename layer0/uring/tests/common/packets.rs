use std::mem;

use dope_sys::{io::reactor::complete, ring::Source, table::token};
use dope_uring::Backend;

use crate::common::cleanup;

type Entry = <Backend as Source>::Entry<()>;
type Outcome = <Entry as complete::Entry>::Outcome;
type Returned = <Outcome as complete::Outcome>::Returned;
type Token = <Backend as token::Source>::Token<cleanup::Host>;

type Flags = <Entry as complete::Entry>::Flags;

pub fn outcome(raw: i32) -> Outcome {
    // SAFETY: the native result is transparent over i32 and admits every kernel word.
    unsafe { mem::transmute(raw) }
}

pub fn rejected(value: Returned) -> i32 {
    // SAFETY: Returned preserves the transparent native result without changing its bits.
    unsafe { mem::transmute(value) }
}

pub fn flags(bits: u32) -> Flags {
    // SAFETY: Flags is transparent over u32 and admits every kernel bit pattern.
    unsafe { mem::transmute(bits) }
}

pub fn token(raw: u64) -> Token {
    // SAFETY: the native token is transparent over u64 and admits every kernel word.
    unsafe { mem::transmute(raw) }
}
