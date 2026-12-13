use dope_fiber::reply::{
    input::Record,
    usage::{self, Bytes},
};
use o3::{
    buffer::{View, hold, resident, storage::Owned},
    mem::slot,
};
use std::{convert::Infallible, mem, num::NonZero};

use crate::common::storage::replies::support::Drops;

pub enum Phase {
    Register,
    Retire,
    Batch,
    ForgetBatch,
}

pub const SCALAR: [u8; 32] = [7; 32];

pub struct Refuse<D: usage::Footprint>(pub D::Amount);

impl<D: usage::Footprint> usage::Footprint for Refuse<D> {
    type Amount = D::Amount;

    fn footprint(&self) -> Self::Amount {
        self.0
    }
}

impl<D: usage::Footprint> Record<D> for Refuse<D> {
    type Error = ();

    fn try_write<'p, B>(self, _: slot::Vacant<'p, D, B>) -> Result<slot::Occupied<'p, D, B>, ()> {
        Err(())
    }
}

pub struct Span<'a>(pub &'a [u8], pub NonZero<u32>);

impl usage::Footprint for Span<'_> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        usage::Counted::new(self.0.len() as u32, self.1)
    }
}

impl usage::Footprint for &mut Span<'_> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        usage::Footprint::footprint(&**self)
    }
}

impl<'a> Record<Span<'a>> for &mut Span<'a> {
    type Error = Infallible;

    fn try_write<'p, B>(
        self,
        out: slot::Vacant<'p, Span<'a>, B>,
    ) -> Result<slot::Occupied<'p, Span<'a>, B>, Self::Error> {
        Ok(out.insert(Span(mem::take(&mut self.0), self.1)))
    }
}

type Row<'d> = Owned<resident::Budget<'d>>;

pub struct CopyRow<'p, 'd> {
    pub data: View<'p, [u8]>,
    pub budget: resident::Budget<'d>,
    pub address: &'p mut *const Row<'d>,
}

impl usage::Footprint for CopyRow<'_, '_> {
    type Amount = usage::Counted;

    fn footprint(&self) -> Self::Amount {
        usage::Counted::new(self.data.len() as u32, NonZero::<u32>::MIN)
    }
}

impl<'d> Record<Row<'d>> for CopyRow<'_, 'd> {
    type Error = hold::Error;

    fn try_write<'p, B>(
        self,
        mut out: slot::Vacant<'p, Row<'d>, B>,
    ) -> Result<slot::Occupied<'p, Row<'d>, B>, hold::Error> {
        *self.address = out.as_mut_ptr();
        hold::raw::Retain::try_copy(self.data, self.budget, out)
    }
}

pub struct Scalar<'a, B = [u8; 32]> {
    pub(crate) bytes: B,
    pub(crate) drops: &'a Drops,
}

impl<B: AsRef<[u8]>> usage::Footprint for Scalar<'_, B> {
    type Amount = Bytes;

    fn footprint(&self) -> Bytes {
        Bytes::new(self.bytes.as_ref().len())
    }
}

impl<B> Drop for Scalar<'_, B> {
    fn drop(&mut self) {
        self.drops.record();
    }
}
