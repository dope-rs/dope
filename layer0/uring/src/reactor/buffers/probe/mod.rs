use dope_sys::memory;
pub use payload::Payload;

use crate::reactor::buffers::{self, cleanup::Pending};

mod payload;

#[derive(Debug)]
pub struct Canary<L: memory::raw::Canary> {
    pub(in crate::reactor) producer: buffers::raw::Producer<L>,
    pub(super) context: buffers::raw::Context<L>,
}

impl<L: memory::raw::Canary> From<Canary<L>> for Pending {
    fn from(canary: Canary<L>) -> Self {
        Self {
            current: canary.producer.into_region(),
            context: Some(canary.context.into_region()),
        }
    }
}
