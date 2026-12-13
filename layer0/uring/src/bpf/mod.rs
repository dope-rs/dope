use dope_sys::Errno;
use std::num::NonZero;

mod program;
mod sealed;

pub use sealed::{link::Link, map::Map};

#[derive(Debug)]
pub enum KeyError {
    Lookup(Errno),
    Resolve(NonZero<i32>),
    KeyMap(Errno),
    Install(Errno),
    Crypto(NonZero<i32>),
}
