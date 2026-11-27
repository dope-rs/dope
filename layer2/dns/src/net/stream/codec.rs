use std::num::NonZero;

use dope::manifold::client::session::codec::{Codec, staging, storage};
use o3::buffer::{self, resident, resident::staging::Plan, write::consume::scope};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Input(scope::Error),
    Truncated { actual: usize, required: usize },
}

/// Network-order unsigned 16-bit DNS stream framing.
pub struct Prefix;

impl Prefix {
    pub fn required(bytes: &[u8]) -> NonZero<usize> {
        let length = match bytes {
            [first, second, ..] => usize::from(u16::from_be_bytes([*first, *second])),
            _ => 0,
        };
        NonZero::<usize>::MIN.saturating_add(1 + length)
    }

    pub fn finish(bytes: &[u8]) -> Result<(), Error> {
        if bytes.is_empty() {
            Ok(())
        } else {
            Err(Error::Truncated {
                actual: bytes.len(),
                required: Self::required(bytes).get(),
            })
        }
    }
}

impl Codec for Prefix {
    type Staging = staging::Buffered;
    type State<'d> = ();
    type Storage<S> = S;

    fn staging(&self) -> <Self::Staging as staging::Policy>::Spec {
        const WARM: usize = 16 * 1024;
        let limit = size_of::<u16>() + usize::from(u16::MAX);
        Plan::new(limit.min(WARM), limit)
    }

    fn state<'d>(&self, _: resident::Budget<'d>) {}

    fn storage<'d, S>(&self, source: S, _: &()) -> S {
        source
    }

    fn source<S: buffer::raw::Source>(storage: &S) -> &S {
        storage
    }

    fn edit<S>(storage: &mut S) -> storage::Edit<'_, S> {
        storage::Edit::new(storage)
    }
}
