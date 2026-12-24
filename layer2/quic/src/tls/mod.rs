use crate::codec;
use std::ops;

mod fit;
mod hand;
mod keys;
mod space;
mod spaces;

pub(crate) use fit::Fit;
pub(crate) use hand::Hand;
pub(crate) use keys::Keys;
pub(crate) use spaces::Spaces;

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Opened {
    pub(crate) number: u64,
    pub(crate) frames: ops::Range<usize>,
    pub(crate) is_first: bool,
}

/// result of a handshake packet
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum Got {
    Junk,
    Fine,
    Close {
        app: bool,
        code: codec::Varint,
        reason: Vec<u8>,
    },
}
