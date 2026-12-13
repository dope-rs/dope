use std::{convert::Infallible, num::NonZero};

use o3::buffer::{hold, write::consume};

use o3::buffer::resident::{
    self,
    staging::{Buf, reserve},
};

use crate::client::session::codec::staging::{Bound, Limit};

/// Exact incremental staging selected by the codec's storage policy.
pub trait Buffer<'d>: hold::raw::Stage<'d> {
    fn limit(&self) -> Limit;
    fn try_reserve(
        &mut self,
        target: Option<NonZero<usize>>,
    ) -> Result<Self::Staged, reserve::Error>;
    /// Borrows incremental storage only when this mode owns a buffer.
    fn buffered(&mut self) -> Option<&mut Buf<'d, Self::Payer>>;
}

impl<'d, P: resident::Payer> Buffer<'d> for Buf<'d, P> {
    fn limit(&self) -> Limit {
        Limit(Bound::Buffered(self.plan().ceiling()))
    }

    fn try_reserve(&mut self, target: Option<NonZero<usize>>) -> Result<(), reserve::Error> {
        match target {
            Some(target) => Buf::try_reserve(self, target.get()),
            None => Buf::try_grow(self),
        }
    }

    fn buffered(&mut self) -> Option<&mut Self> {
        Some(self)
    }
}

impl<'d, P: resident::Payer> Buffer<'d> for hold::raw::Empty<'d, P> {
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
    fn buffered(&mut self) -> Option<&mut Buf<'d, P>> {
        None
    }
}
