use crate::wire::packet::{self, header};
use o3::buffer::bytes::scope;
use std::num::NonZero;

mod cipher;
pub mod error;
pub mod op;
mod plain;
mod sealed;
pub mod sha256;

pub trait KeyOperation: op::Boundary {}
impl KeyOperation for op::Open {}
impl KeyOperation for op::Seal {}

pub(crate) use plain::Plain;
pub(in crate::security) use sealed::digests::Context;
pub(crate) use sealed::keys::Generation;
pub use sealed::keys::{Key, Opened, Unmasked};

pub(crate) fn draft<O: scope::Output<{ packet::TAG_LEN }>>(
    out: O,
    start: usize,
    at: NonZero<usize>,
    bytes: NonZero<u16>,
) -> Result<scope::Draft<O, { header::SAMPLE_OFFSET }, { packet::TAG_LEN }>, error::Error> {
    match scope::Draft::try_at(out, start, at) {
        Ok(draft) => Ok(draft),
        Err(_) => Err(error::Error::Sample {
            actual: usize::from(bytes.get()),
            required: at.get() + header::SAMPLE_END,
        }),
    }
}
