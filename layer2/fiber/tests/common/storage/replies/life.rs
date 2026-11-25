use std::convert;

use dope_fiber::{
    reply::{
        usage,
        usage::{Bytes, Usage, Values},
    },
};

use crate::common::storage::replies::support::{Counted, Drops};

pub struct Mismatch<'a>(pub(crate) &'a Drops);

impl<'a> usage::Build<Counted<'a>> for Mismatch<'a> {
    type Error = convert::Infallible;

    fn usage(&self) -> usage::Usage {
        Usage::new(Bytes::ZERO, Values::new(1))
    }

    fn try_build(self) -> Result<Counted<'a>, Self::Error> {
        Ok(Counted {
            failure: Some(1),
            bytes: 0,
            drops: self.0,
        })
    }
}
