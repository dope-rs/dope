use dope_net::link::egress;
use o3::{
    base::num::bounded::Overflow,
    buffer::{bytes::bounded, pool, storage},
};

mod sealed;
pub use sealed::source::{Cursor, Source};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Prefix(Overflow<{ bounded::MAX as u32 }>),
    Body(Overflow<{ bounded::MAX as u32 }>),
    Wire(Overflow<{ bounded::MAX as u32 }>),
    Empty(storage::Zero),
    PrefixResident(egress::ResidentOut),
    BodyResident(egress::ResidentOut),
    Resident(egress::Overflow<egress::Resident>),
}

/// Initial validation retains both owners and the exact failing component.
pub struct Rejected<C> {
    parts: (pool::Cursor, C),
    cause: Error,
}

impl<C> Rejected<C> {
    pub fn into_parts(self) -> (pool::Cursor, C, Error) {
        let (prefix, body) = self.parts;
        (prefix, body, self.cause)
    }
}
