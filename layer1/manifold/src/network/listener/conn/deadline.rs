use dope_core::driver::schedule::clock;

pub use crate::network::listener::writer::deadline::Kind;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Disabled,
    Sealed,
    Overflow(clock::Range),
}
