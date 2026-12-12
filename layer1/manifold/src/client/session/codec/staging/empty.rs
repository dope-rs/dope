use std::{convert::Infallible, marker, num::NonZero};

use o3::{
    buffer::{
        resident::{
            self,
            staging::{Buf, reserve},
        },
        write::consume,
    },
    mem::rc,
};

use crate::client::session::codec::staging::{Bound, Buffer, Direct, Limit};

/// Zero-capacity staging buffer for codecs that retain no incremental input.
pub struct Empty<'d, P> {
    brand: marker::PhantomData<(*mut &'d (), P)>,
}

impl<P> TryFrom<&Direct> for Empty<'_, P> {
    /// The direct pool has no capacity to exhaust, so acquisition is total.
    type Error = rc::Error;

    fn try_from(_: &Direct) -> Result<Self, Self::Error> {
        Ok(Self {
            brand: marker::PhantomData,
        })
    }
}

impl<'d, P: resident::Payer> Buffer<'d> for Empty<'d, P> {
    type Payer = P;
    type Staged = Infallible;

    fn limit(&self) -> Limit {
        Limit(Bound::Direct)
    }
    fn try_reserve(
        &mut self,
        target: Option<NonZero<usize>>,
    ) -> Result<Infallible, reserve::Error> {
        Err(reserve::Error::Capacity(consume::Error::empty(
            target.unwrap_or(NonZero::<usize>::MIN),
        )))
    }
    fn staged(&self, proof: &Infallible) -> &Buf<'d, P> {
        match *proof {}
    }
    fn staged_mut(&mut self, proof: &Infallible) -> &mut Buf<'d, P> {
        match *proof {}
    }
    fn buffered(&mut self) -> Option<&mut Buf<'d, P>> {
        None
    }
}

const _: () = assert!(size_of::<Empty<'static, ()>>() == 0);
