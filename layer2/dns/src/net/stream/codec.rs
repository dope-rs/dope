use std::num::NonZero;

use dope::manifold::client::session::codec::{Codec, staging};
use o3::buffer::{resident, resident::staging::Plan};

pub(super) const HEADER: usize = size_of::<u16>();
pub(super) const MAX_FRAME: usize = HEADER + u16::MAX as usize;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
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
        NonZero::<usize>::MIN.saturating_add(HEADER - 1 + length)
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
    type State<'d, P: resident::Payer> = ();
    type Storage<S> = S;

    fn staging(&self) -> <Self::Staging as staging::Policy>::Spec {
        const WARM: usize = 16 * 1024;
        Plan::new(MAX_FRAME.min(WARM), MAX_FRAME)
    }

    fn input<'d, S, P: resident::Payer>(&self, source: S, _: resident::Budget<'d, P>) -> (S, ()) {
        (source, ())
    }
}
