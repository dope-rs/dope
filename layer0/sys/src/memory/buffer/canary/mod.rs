use crate::{
    io::Retry,
    memory::{self, buffer, buffer::provided},
};

mod failure;

pub use failure::Failure;

/// One owner retains canary payloads and registration entries.
pub trait Storage: Sized {
    type Layout: buffer::Canary;
    type State: Retry<Owner: From<Self>> + memory::Failure;
    type Error: provided::Failure<Cleanup = Self::State>;

    fn new() -> Result<Self, Self::Error>;
}
