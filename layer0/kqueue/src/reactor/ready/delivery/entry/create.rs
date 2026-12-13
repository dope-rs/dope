use dope_sys::io::{reactor::complete, socket};

/// Constructs a completion retaining the opened socket or its exact failure.
pub trait Create<O, H>: complete::Event {
    fn created(key: Self::Key, slot: O, result: Result<H, socket::Create>) -> Self;
}
