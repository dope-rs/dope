use dope_fiber::reply::usage::{self, Bytes};

use crate::common::storage::replies::support::Drops;

pub const SCALAR: [u8; 32] = [7; 32];

pub struct Span<'a>(pub &'a [u8]);

impl usage::Footprint for Span<'_> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        usage::Counted::new(
            u32::try_from(self.0.len()).expect("fixture length"),
            std::num::NonZero::<u32>::MIN,
        )
    }
}

pub struct Scalar<'a> {
    pub(crate) bytes: [u8; 32],
    pub(crate) drops: &'a Drops,
}

impl usage::Footprint for Scalar<'_> {
    type Amount = Bytes;

    fn footprint(&self) -> Bytes {
        Bytes::new(self.bytes.len())
    }
}

impl Drop for Scalar<'_> {
    fn drop(&mut self) {
        self.drops.record();
    }
}
